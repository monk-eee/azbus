//! Large messages arrive whole and separate, whatever else happens on the connection.

use azbus::amqp_conn::{BrokerState, DEFAULT_MAX_MESSAGE_SIZE, serve_connection};
use azbus::store::BrokerStore;
use azbus::wire::{EntityName, NewMessage, QueueConfig, SequenceNumber, SubQueue};
use azbus_amqp::{
    AmqpError, AmqpMessage, Attach, Begin, DeliveryState, Detach, Flow, Frame, MessageBody, Open,
    PROTOCOL_AMQP, Performative, Role, Terminus, Transfer,
};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

const LARGE: usize = 100_000;

struct Client {
    io: DuplexStream,
    broker: BrokerState,
    connection: exec::JoinHandle<Result<(), AmqpError>>,
}

impl Client {
    /// Opens a connection with one session and a sender link to each of `orders` (handle 0)
    /// and `other` (handle 1). The pipe holds only 64 bytes, so a finished write means the
    /// broker has read all but the last few.
    async fn connect() -> Self {
        Self::connect_with_limit(DEFAULT_MAX_MESSAGE_SIZE).await
    }

    async fn connect_with_limit(max_message_size: usize) -> Self {
        let store = BrokerStore::open(Location::Memory, Arc::new(SystemClock), exec::spawner())
            .await
            .expect("store");
        for name in ["orders", "other"] {
            store
                .ensure_queue(QueueConfig::new(queue(name)))
                .await
                .expect("queue");
        }
        let broker =
            BrokerState::new(store, "partial-frames").with_max_message_size(max_message_size);
        let (io, server) = tokio::io::duplex(64);
        let connection = exec::spawn(serve_connection(server, broker.clone()));
        let mut client = Self {
            io,
            broker,
            connection,
        };
        client.io.write_all(&PROTOCOL_AMQP).await.expect("header");
        client.io.read_exact(&mut [0; 8]).await.expect("header");
        let open = Performative::Open(Open {
            container_id: "client".to_owned(),
            hostname: None,
            max_frame_size: 65_536,
            channel_max: 8,
            idle_timeout_ms: None,
        });
        let begin = Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 1,
            incoming_window: 2048,
            outgoing_window: 2048,
            handle_max: 8,
        });
        for (request, replies) in [
            (open, 1),
            (begin, 1),
            (attach(0, Role::Sender, "orders"), 2),
            (attach(1, Role::Sender, "other"), 2),
        ] {
            client.io.write_all(&frame(&request)).await.expect("write");
            for _ in 0..replies {
                client.read().await.expect("reply");
            }
        }
        client
    }

    /// Writes in small pieces while other queues keep waking the connection.
    async fn write_interrupted(&mut self, bytes: &[u8]) {
        for piece in bytes.chunks(997) {
            if self.io.write_all(piece).await.is_err() {
                return;
            }
            self.broker.notify_waiters();
        }
    }

    async fn write(&mut self, performative: &Performative) {
        let wire = frame(performative);
        self.io.write_all(&wire).await.expect("write");
    }

    /// The id of the next message the broker accepts.
    async fn accepted(&mut self) -> u32 {
        let reply = self.read().await;
        let Some(Performative::Disposition(disposition)) = reply else {
            panic!("expected the message to be accepted, got {reply:?}");
        };
        assert_eq!(disposition.state, Some(DeliveryState::Accepted));
        disposition.first
    }

    /// The next frame, or `None` when the broker closed the connection.
    async fn read(&mut self) -> Option<Performative> {
        let mut header = [0; 8];
        let limit = std::time::Duration::from_secs(20);
        tokio::time::timeout(limit, self.io.read_exact(&mut header))
            .await
            .expect("the broker sent no reply")
            .ok()?;
        let size = Frame::validate_header_size(header, 65_536).expect("size");
        let mut body = vec![0; size - 8];
        self.io.read_exact(&mut body).await.ok()?;
        let frame = Frame::decode_parts(header, &body, 65_536).expect("frame");
        Some(Performative::decode(&frame.body).expect("performative"))
    }

    async fn stored(&self, name: &str) -> Vec<Vec<u8>> {
        self.broker
            .store
            .peek(queue(name), SubQueue::Main, SequenceNumber(0), 10)
            .await
            .expect("peek")
            .into_iter()
            .map(|message| message.body)
            .collect()
    }
}

pub(crate) fn queue(name: &str) -> EntityName {
    EntityName::parse(name).expect("name")
}

pub(crate) fn attach(handle: u32, role: Role, name: &str) -> Performative {
    let queue = Some(Terminus::with_address(name));
    let (source, target) = match role {
        Role::Sender => (None, queue),
        Role::Receiver => (queue, None),
    };
    Performative::Attach(Attach {
        name: format!("link-{handle}"),
        handle,
        role,
        snd_settle_mode: None,
        rcv_settle_mode: None,
        source,
        target,
        is_coordinator: false,
        initial_delivery_count: (role == Role::Sender).then_some(0),
        max_message_size: None,
        properties: Vec::new(),
    })
}

pub(crate) fn credit(handle: u32, link_credit: u32) -> Performative {
    Performative::Flow(Flow {
        next_incoming_id: Some(1),
        incoming_window: 2048,
        next_outgoing_id: 1,
        outgoing_window: 2048,
        handle: Some(handle),
        delivery_count: Some(0),
        link_credit: Some(link_credit),
        available: None,
        drain: false,
        echo: false,
    })
}

pub(crate) fn frame(performative: &Performative) -> Vec<u8> {
    Frame::amqp(0, performative.encode())
        .encode()
        .expect("frame")
}

pub(crate) fn message(body: &[u8]) -> Vec<u8> {
    AmqpMessage {
        body: MessageBody::Data(vec![body.to_vec()]),
        ..AmqpMessage::default()
    }
    .encode()
}

/// One message as the frames an SDK sends, split where the negotiated size requires.
fn frames(handle: u32, id: u32, body: &[u8]) -> Vec<Vec<u8>> {
    frames_of(65_000, handle, id, body)
}

fn frames_of(size: usize, handle: u32, id: u32, body: &[u8]) -> Vec<Vec<u8>> {
    let message = message(body);
    let mut parts = message.chunks(size).peekable();
    let mut frames = Vec::new();
    while let Some(part) = parts.next() {
        frames.push(frame(&Performative::Transfer(Transfer {
            handle,
            delivery_id: Some(id),
            delivery_tag: Some(id.to_be_bytes().to_vec()),
            message_format: 0,
            settled: false,
            more: parts.peek().is_some(),
            state: None,
            aborted: false,
            payload: part.to_vec(),
        })));
    }
    frames
}

fn send(id: u32, body: &[u8]) -> Vec<u8> {
    frames(0, id, body).concat()
}

async fn assert_accepted(mut client: Client, body: &[u8]) {
    assert_eq!(client.accepted().await, 1);
    assert!(
        client.stored("orders").await == [body],
        "stored something else"
    );
    drop(client.io);
    assert_eq!(client.connection.await.expect("task"), Ok(()));
}

#[test]
fn a_large_send_survives_activity_on_other_queues() {
    block_on_with(&BootOptions::new("azbus-large-send"), |_| async {
        let body = vec![b'x'; LARGE];
        let mut client = Client::connect().await;
        client.write_interrupted(&send(1, &body)).await;
        assert_accepted(client, &body).await;
    })
    .expect("arty boot");
}

/// Losing the start of a frame would make the broker read message content as frames.
#[test]
fn message_content_is_never_taken_for_a_frame() {
    block_on_with(&BootOptions::new("azbus-frame-content"), |_| async {
        let inner = send(9, b"inner");
        let body = [vec![b'x'; 5000], inner.clone(), vec![b'y'; 5000]].concat();
        let wire = send(1, &body);
        let start = wire
            .windows(inner.len())
            .position(|window| window == inner)
            .expect("inner frame");
        let mut client = Client::connect().await;
        client.io.write_all(&wire[..start]).await.expect("write");
        client.broker.notify_waiters();
        let _ = client.io.write_all(&wire[start..]).await;
        assert_accepted(client, &body).await;
    })
    .expect("arty boot");
}

#[test]
fn a_connection_that_ends_inside_a_frame_is_an_error() {
    block_on_with(&BootOptions::new("azbus-cut-frame"), |_| async {
        for length in [3, 8, 500] {
            let mut client = Client::connect().await;
            let wire = send(1, &[b'x'; 1000]);
            client.write_interrupted(&wire[..length]).await;
            drop(client.io);
            let result = client.connection.await.expect("task");
            assert_eq!(result, Err(AmqpError::Truncated), "{length} bytes");
        }
    })
    .expect("arty boot");
}

/// The 250 ms check for waiting receivers interrupts reads too.
#[test]
fn a_slow_send_survives_a_waiting_receiver_on_the_same_connection() {
    block_on_with(&BootOptions::new("azbus-slow-send"), |_| async {
        let body = vec![b'x'; 5000];
        let mut client = Client::connect().await;
        client.write(&attach(2, Role::Receiver, "other")).await;
        client.read().await.expect("attach");
        client.write(&credit(2, 1)).await;
        let wire = send(1, &body);
        client.io.write_all(&wire[..3000]).await.expect("write");
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let _ = client.io.write_all(&wire[3000..]).await;
        assert_accepted(client, &body).await;
    })
    .expect("arty boot");
}

#[test]
fn large_messages_on_two_links_of_one_session_stay_apart() {
    block_on_with(&BootOptions::new("azbus-two-links"), |_| async {
        let (a, b) = (vec![b'a'; LARGE], vec![b'b'; LARGE]);
        let mut client = Client::connect().await;
        let (to_orders, to_other) = (frames(0, 1, &a), frames(1, 2, &b));
        for (first, second) in to_orders.iter().zip(&to_other) {
            for wire in [first, second] {
                client.io.write_all(wire).await.expect("write");
            }
        }
        assert_eq!(client.accepted().await, 1);
        assert_eq!(client.accepted().await, 2);
        assert!(client.stored("orders").await == [a]);
        assert!(client.stored("other").await == [b]);
    })
    .expect("arty boot");
}

#[test]
fn an_unfinished_message_ends_with_its_link() {
    block_on_with(&BootOptions::new("azbus-closed-link"), |_| async {
        let mut client = Client::connect().await;
        let unfinished = &frames(0, 1, &vec![b'a'; LARGE])[0];
        client.io.write_all(unfinished).await.expect("write");
        let detach = Performative::Detach(Detach {
            handle: 0,
            closed: true,
            error: None,
        });
        client.write(&detach).await;
        assert!(matches!(client.read().await, Some(Performative::Detach(_))));

        let next = frames(1, 2, b"next").concat();
        client.io.write_all(&next).await.expect("write");
        assert_eq!(client.accepted().await, 2);
        assert!(client.stored("orders").await.is_empty());
        assert_eq!(client.stored("other").await, [b"next"]);
    })
    .expect("arty boot");
}

#[test]
fn a_cancelled_send_is_not_stored() {
    block_on_with(&BootOptions::new("azbus-aborted"), |_| async {
        let mut client = Client::connect().await;
        let unfinished = &frames(0, 1, &vec![b'a'; LARGE])[0];
        client.io.write_all(unfinished).await.expect("write");
        let abort = Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: Some(1),
            delivery_tag: None,
            message_format: 0,
            settled: false,
            more: false,
            state: None,
            aborted: true,
            payload: b"ignored".to_vec(),
        });
        client.write(&abort).await;

        client.io.write_all(&send(2, b"next")).await.expect("write");
        assert_eq!(client.accepted().await, 2, "a cancelled send has no reply");
        assert_eq!(client.stored("orders").await, [b"next"]);
    })
    .expect("arty boot");
}

#[test]
fn a_message_may_reach_the_advertised_size_but_not_exceed_it() {
    block_on_with(&BootOptions::new("azbus-size-limit"), |_| async {
        let mut client = Client::connect().await;
        let limit = 256 * 1024;
        let overhead = message(&vec![b'x'; limit]).len() - limit;
        let largest = vec![b'x'; limit - overhead];
        client
            .io
            .write_all(&send(1, &largest))
            .await
            .expect("write");
        assert_eq!(client.accepted().await, 1);

        let too_large = vec![b'y'; limit - overhead + 1];
        client
            .io
            .write_all(&send(2, &too_large))
            .await
            .expect("write");
        let Some(Performative::Disposition(refused)) = client.read().await else {
            panic!("expected the message to be rejected");
        };
        let Some(DeliveryState::Rejected { error: Some(error) }) = refused.state else {
            panic!("expected an error, got {:?}", refused.state);
        };
        assert_eq!(error.condition, "amqp:link:message-size-exceeded");
        assert!(client.stored("orders").await == [largest]);

        client.io.write_all(&send(3, b"next")).await.expect("write");
        assert_eq!(client.accepted().await, 3, "the link keeps working");
    })
    .expect("arty boot");
}

#[test]
fn large_deliveries_fit_the_frame_size_of_the_client() {
    block_on_with(&BootOptions::new("azbus-large-receive"), |_| async {
        let mut client = Client::connect().await;
        let bodies = [vec![b'a'; LARGE], b"small".to_vec(), vec![b'c'; 200_000]];
        let waiting = bodies.iter().map(|body| NewMessage {
            body: body.clone(),
            ..NewMessage::default()
        });
        let store = &client.broker.store;
        store
            .enqueue(queue("orders"), waiting.collect())
            .await
            .expect("fill");
        client.write(&attach(2, Role::Receiver, "orders")).await;
        client.read().await.expect("attach");
        client.write(&credit(2, 3)).await;

        for (id, body) in (1..).zip(&bodies) {
            let mut payload = Vec::new();
            loop {
                // `read` refuses frames above the 65,536 bytes this client announced.
                let Some(Performative::Transfer(part)) = client.read().await else {
                    panic!("expected a delivery");
                };
                assert_eq!(part.delivery_id, Some(id));
                payload.extend(part.payload);
                if !part.more {
                    break;
                }
            }
            let message = AmqpMessage::decode(&payload).expect("message");
            assert!(message.body == MessageBody::Data(vec![body.clone()]));
        }
    })
    .expect("arty boot");
}

/// Clients stop when the session's window is used up, until the broker renews it.
#[test]
fn a_session_can_send_more_frames_than_its_window() {
    block_on_with(&BootOptions::new("azbus-session-window"), |_| async {
        let mut client = Client::connect().await;
        // The first transfer has number 1, and the broker announced a window of 2,048.
        let (mut next, mut limit) = (1, 1 + 2048);
        for id in 1..=900 {
            let frames = frames_of(100, 0, id, &[b'x'; 250]);
            assert_eq!(frames.len(), 3);
            for wire in frames {
                while next == limit {
                    if let Some(Performative::Flow(flow)) = client.read().await {
                        limit = flow.next_incoming_id.expect("id") + flow.incoming_window;
                    }
                }
                client.io.write_all(&wire).await.expect("write");
                next += 1;
            }
            loop {
                match client.read().await.expect("closed") {
                    Performative::Flow(flow) => {
                        limit = flow.next_incoming_id.expect("id") + flow.incoming_window;
                    }
                    Performative::Disposition(done) => {
                        assert_eq!(
                            (done.first, done.state),
                            (id, Some(DeliveryState::Accepted))
                        );
                        break;
                    }
                    other => panic!("unexpected {other:?}"),
                }
            }
        }
        assert!(next > 2 * 1024 + 1);
    })
    .expect("arty boot");
}

#[test]
fn a_client_that_asks_for_a_flow_gets_one() {
    block_on_with(&BootOptions::new("azbus-echo"), |_| async {
        let mut client = Client::connect().await;
        client.io.write_all(&send(1, b"one")).await.expect("write");
        assert_eq!(client.accepted().await, 1);
        for handle in [Some(0), None] {
            let Performative::Flow(mut ask) = credit(0, 0) else {
                unreachable!()
            };
            ask.handle = handle;
            ask.link_credit = None;
            ask.delivery_count = None;
            ask.echo = true;
            client.write(&Performative::Flow(ask)).await;
            let Some(Performative::Flow(reply)) = client.read().await else {
                panic!("expected a flow");
            };
            assert_eq!(reply.handle, handle);
            assert_eq!(reply.next_incoming_id, Some(2));
            assert_eq!(reply.incoming_window, 2048);
            assert_eq!(reply.link_credit, handle.map(|_| 999));
        }
    })
    .expect("arty boot");
}

fn body_of(payload: &[u8]) -> Vec<u8> {
    match AmqpMessage::decode(payload).expect("message").body {
        MessageBody::Data(data) => data.concat(),
        other => panic!("unexpected {other:?}"),
    }
}

/// A flow from a client that has seen `seen` transfer frames and takes `window` more.
fn client_flow(seen: u32, window: u32, link: Option<(u32, u32)>) -> Flow {
    Flow {
        next_incoming_id: Some(1 + seen),
        incoming_window: window,
        next_outgoing_id: 1,
        outgoing_window: 2048,
        handle: link.map(|(handle, _)| handle),
        delivery_count: link.map(|_| 0),
        link_credit: link.map(|(_, credit)| credit),
        available: None,
        drain: false,
        echo: false,
    }
}

impl Client {
    /// Stores one message in `orders` for each body, and attaches a receiver with handle 2.
    async fn receive_later(&mut self, bodies: &[Vec<u8>]) {
        for (id, body) in (1..).zip(bodies) {
            self.write_interrupted(&send(id, body)).await;
            assert_eq!(self.accepted().await, id);
        }
        self.write(&attach(2, Role::Receiver, "orders")).await;
        self.read().await.expect("attached");
    }

    async fn transfer(&mut self) -> Transfer {
        match self.read().await {
            Some(Performative::Transfer(transfer)) => transfer,
            other => panic!("expected a transfer, got {other:?}"),
        }
    }

    /// Asks for a flow, which would come after any transfer that was already sent.
    async fn expect_nothing_more(&mut self, seen: u32) {
        let mut ask = client_flow(seen, 0, None);
        ask.echo = true;
        self.write(&Performative::Flow(ask)).await;
        let reply = self.read().await;
        assert!(matches!(reply, Some(Performative::Flow(_))), "{reply:?}");
    }
}

#[test]
fn deliveries_wait_for_the_window_of_the_client() {
    block_on_with(&BootOptions::new("azbus-client-window"), |_| async {
        let mut client = Client::connect().await;
        let bodies: Vec<_> = (0..10).map(|n| vec![n; 20]).collect();
        client.receive_later(&bodies).await;
        let mut received = Vec::new();
        for window in [3, 1, 6] {
            let seen = u32::try_from(received.len()).expect("fits");
            let link = (seen == 0).then_some((2, 10));
            client
                .write(&Performative::Flow(client_flow(seen, window, link)))
                .await;
            for _ in 0..window {
                received.push(body_of(&client.transfer().await.payload));
            }
            client.expect_nothing_more(seen + window).await;
        }
        assert_eq!(received, bodies);
    })
    .expect("arty boot");
}

#[test]
fn a_large_delivery_continues_after_the_next_flow() {
    block_on_with(&BootOptions::new("azbus-client-window-large"), |_| async {
        let mut client = Client::connect().await;
        client.receive_later(&[vec![b'x'; LARGE]]).await;
        client
            .write(&Performative::Flow(client_flow(0, 1, Some((2, 5)))))
            .await;
        let first = client.transfer().await;
        assert!(first.more);
        client.expect_nothing_more(1).await;

        // The answer to a drain counts the message, so it comes after the rest of it.
        let mut drain = client_flow(1, 1, Some((2, 5)));
        drain.drain = true;
        client.write(&Performative::Flow(drain)).await;
        let second = client.transfer().await;
        assert!(!second.more);
        let whole = [first.payload, second.payload].concat();
        assert_eq!(body_of(&whole), vec![b'x'; LARGE]);
        let Some(Performative::Flow(drained)) = client.read().await else {
            panic!("expected the link to be drained");
        };
        assert_eq!(
            (drained.link_credit, drained.delivery_count),
            (Some(0), Some(5))
        );
        assert_eq!(drained.next_outgoing_id, 3, "after both transfers");
    })
    .expect("arty boot");
}

#[test]
fn a_link_that_closes_takes_its_waiting_delivery_with_it() {
    block_on_with(&BootOptions::new("azbus-client-window-detach"), |_| async {
        let mut client = Client::connect().await;
        client.receive_later(&[vec![b'x'; LARGE]]).await;
        client
            .write_interrupted(&frames(1, 2, b"small").concat())
            .await;
        assert_eq!(client.accepted().await, 2);
        client
            .write(&Performative::Flow(client_flow(0, 1, Some((2, 5)))))
            .await;
        assert!(client.transfer().await.more);
        client
            .write(&Performative::Detach(Detach {
                handle: 2,
                closed: true,
                error: None,
            }))
            .await;
        let reply = client.read().await;
        assert!(matches!(reply, Some(Performative::Detach(_))), "{reply:?}");

        client.write(&attach(3, Role::Receiver, "other")).await;
        client.read().await.expect("attached");
        client
            .write(&Performative::Flow(client_flow(1, 5, Some((3, 5)))))
            .await;
        assert_eq!(body_of(&client.transfer().await.payload), b"small");
    })
    .expect("arty boot");
}

#[test]
fn two_busy_links_take_turns_when_the_window_opens_one_frame_at_a_time() {
    block_on_with(&BootOptions::new("azbus-client-window-turns"), |_| async {
        let mut client = Client::connect().await;
        client.receive_later(&vec![b"orders".to_vec(); 5]).await;
        for id in 6..=10 {
            let wire = frames(1, id, b"other").concat();
            client.write_interrupted(&wire).await;
            assert_eq!(client.accepted().await, id);
        }
        client.write(&attach(3, Role::Receiver, "other")).await;
        client.read().await.expect("attached");
        for handle in [2, 3] {
            let credit = client_flow(0, 0, Some((handle, 5)));
            client.write(&Performative::Flow(credit)).await;
        }
        let mut received = Vec::new();
        for seen in 0..6 {
            let flow = client_flow(seen, 1, None);
            client.write(&Performative::Flow(flow)).await;
            received.push(body_of(&client.transfer().await.payload));
        }
        let from_orders = received.iter().filter(|body| *body == b"orders").count();
        assert_eq!(from_orders, 3, "{received:?}");
    })
    .expect("arty boot");
}

#[test]
fn a_client_can_lower_its_credit_below_what_is_on_the_way() {
    block_on_with(&BootOptions::new("azbus-lower-credit"), |_| async {
        let mut client = Client::connect().await;
        client.receive_later(&vec![b"x".to_vec(); 10]).await;
        let credit = client_flow(0, 100, Some((2, 5)));
        client.write(&Performative::Flow(credit)).await;
        for _ in 0..5 {
            client.transfer().await;
        }
        // The client has seen two messages and wants one more, but five were sent.
        let mut lower = client_flow(2, 100, Some((2, 1)));
        lower.delivery_count = Some(2);
        lower.echo = true;
        for flow in [
            lower,
            Flow {
                echo: true,
                ..client_flow(5, 100, None)
            },
        ] {
            client.write(&Performative::Flow(flow)).await;
            let reply = client.read().await;
            let Some(Performative::Flow(answer)) = reply else {
                panic!("expected no message, got {reply:?}");
            };
            assert!(answer.link_credit.is_none_or(|credit| credit == 0));
        }
        // Without a limit, the rest arrives.
        let mut more = client_flow(5, 100, Some((2, u32::MAX)));
        more.delivery_count = Some(5);
        client.write(&Performative::Flow(more)).await;
        for _ in 0..5 {
            client.transfer().await;
        }
    })
    .expect("arty boot");
}

#[test]
fn a_higher_limit_is_announced_and_enforced() {
    const LIMIT: usize = 1024 * 1024;
    block_on_with(&BootOptions::new("azbus-higher-limit"), |_| async {
        let mut client = Client::connect_with_limit(LIMIT).await;
        client.write(&attach(2, Role::Sender, "orders")).await;
        let Some(Performative::Attach(attached)) = client.read().await else {
            panic!("expected an attach");
        };
        assert_eq!(attached.max_message_size, Some(LIMIT as u64));
        client.read().await.expect("credit");

        let overhead = message(&vec![0; 300_000]).len() - 300_000;
        for (id, length) in [(1, LIMIT - overhead), (2, LIMIT - overhead + 1)] {
            let wire = frames(2, id, &vec![b'x'; length]).concat();
            client.write_interrupted(&wire).await;
            let Some(Performative::Disposition(answer)) = client.read().await else {
                panic!("expected an outcome");
            };
            let accepted = answer.state == Some(DeliveryState::Accepted);
            assert_eq!((answer.first, accepted), (id, id == 1));
        }
        assert_eq!(client.stored("orders").await[0].len(), LIMIT - overhead);
    })
    .expect("arty boot");
}

#[test]
fn messages_of_one_link_keep_their_order_after_a_large_one() {
    block_on_with(&BootOptions::new("azbus-large-order"), |_| async {
        let mut client = Client::connect_with_limit(4 * 1024 * 1024).await;
        let large = vec![b'x'; 3 * 1024 * 1024];
        let mut wire = send(1, &large);
        wire.extend(send(2, b"small"));
        wire.extend(frame(&Performative::Detach(Detach {
            handle: 0,
            closed: true,
            error: None,
        })));
        client.write_interrupted(&wire).await;
        assert_eq!(client.accepted().await, 1);
        assert_eq!(client.accepted().await, 2);
        let reply = client.read().await;
        assert!(matches!(reply, Some(Performative::Detach(_))), "{reply:?}");
        assert!(client.stored("orders").await == [large, b"small".to_vec()]);
    })
    .expect("arty boot");
}

#[test]
fn a_small_delivery_does_not_wait_for_a_large_one_on_another_link() {
    const LARGE: usize = 12 * 1024 * 1024;
    block_on_with(
        &BootOptions::new("azbus-deliveries-take-turns"),
        |_| async {
            let mut client = Client::connect_with_limit(LARGE + 1024).await;
            client.receive_later(&[vec![b'x'; LARGE]]).await;
            client
                .write_interrupted(&frames(1, 2, b"small").concat())
                .await;
            assert_eq!(client.accepted().await, 2);
            client.write(&attach(3, Role::Receiver, "other")).await;
            client.read().await.expect("attached");
            for handle in [2, 3] {
                let credit = client_flow(0, 2048, Some((handle, 1)));
                client.write(&Performative::Flow(credit)).await;
            }
            let (mut large, mut before_small) = (0, None);
            while large < LARGE {
                let part = client.transfer().await;
                if part.payload.ends_with(b"small") {
                    before_small = Some(large);
                } else {
                    large += part.payload.len();
                }
            }
            // The pipe holds 64 bytes, so Azbus can't run ahead of the client.
            let before_small = before_small.expect("the small message came last");
            assert!(before_small < LARGE / 2, "after {before_small} bytes");
        },
    )
    .expect("arty boot");
}

#[test]
fn a_client_gets_all_it_asked_for_without_asking_again() {
    block_on_with(&BootOptions::new("azbus-many-deliveries"), |_| async {
        let mut client = Client::connect().await;
        let waiting = vec![NewMessage::default(); 1600];
        let stored = client.broker.store.enqueue(queue("orders"), waiting).await;
        stored.expect("send");
        client.write(&attach(2, Role::Receiver, "orders")).await;
        client.read().await.expect("attached");
        let credit = client_flow(0, 2048, Some((2, 1600)));
        client.write(&Performative::Flow(credit)).await;
        // With a pause after every 32 messages, this would take 12 seconds.
        let all = async {
            for _ in 0..1600 {
                client.transfer().await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(6), all)
            .await
            .expect("deliveries paused");
    })
    .expect("arty boot");
}
