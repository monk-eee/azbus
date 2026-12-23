//! Frames that arrive in pieces are read whole, whatever else the broker does meanwhile.

use azbus::amqp_conn::{BrokerState, serve_connection};
use azbus::store::BrokerStore;
use azbus::wire::{EntityName, QueueConfig, SequenceNumber, SubQueue};
use azbus_amqp::{
    AmqpError, AmqpMessage, Attach, Begin, DeliveryState, Frame, MessageBody, Open, PROTOCOL_AMQP,
    Performative, Role, Terminus, Transfer,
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
    /// Opens a connection with one sender link to the queue `orders`. The pipe holds only
    /// 64 bytes, so a finished write means the broker has read all but the last few.
    async fn connect() -> Self {
        let store = BrokerStore::open(Location::Memory, Arc::new(SystemClock), exec::spawner())
            .await
            .expect("store");
        store
            .ensure_queue(QueueConfig::new(orders()))
            .await
            .expect("queue");
        let broker = BrokerState::new(store, "partial-frames");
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
        let attach = Performative::Attach(Attach {
            name: "sender".to_owned(),
            handle: 0,
            role: Role::Sender,
            snd_settle_mode: None,
            rcv_settle_mode: None,
            source: Some(Terminus::with_address("client")),
            target: Some(Terminus::with_address("orders")),
            is_coordinator: false,
            initial_delivery_count: Some(0),
            max_message_size: None,
            properties: Vec::new(),
        });
        for (request, replies) in [(open, 1), (begin, 1), (attach, 2)] {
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

    /// The next frame, or `None` when the broker closed the connection.
    async fn read(&mut self) -> Option<Performative> {
        let mut header = [0; 8];
        self.io.read_exact(&mut header).await.ok()?;
        let size = Frame::validate_header_size(header, 262_144).expect("size");
        let mut body = vec![0; size - 8];
        self.io.read_exact(&mut body).await.ok()?;
        let frame = Frame::decode_parts(header, &body, 262_144).expect("frame");
        Some(Performative::decode(&frame.body).expect("performative"))
    }

    async fn stored(&self) -> Vec<Vec<u8>> {
        self.broker
            .store
            .peek(orders(), SubQueue::Main, SequenceNumber(0), 10)
            .await
            .expect("peek")
            .into_iter()
            .map(|message| message.body)
            .collect()
    }
}

fn orders() -> EntityName {
    EntityName::parse("orders").expect("name")
}

fn frame(performative: &Performative) -> Vec<u8> {
    Frame::amqp(0, performative.encode())
        .encode()
        .expect("frame")
}

/// One message as the frames an SDK sends, split where the negotiated size requires.
fn send(id: u32, body: &[u8]) -> Vec<u8> {
    let message = AmqpMessage {
        body: MessageBody::Data(vec![body.to_vec()]),
        ..AmqpMessage::default()
    }
    .encode();
    let mut wire = Vec::new();
    let mut parts = message.chunks(65_000).peekable();
    while let Some(part) = parts.next() {
        wire.extend(frame(&Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: Some(id),
            delivery_tag: Some(id.to_be_bytes().to_vec()),
            message_format: 0,
            settled: false,
            more: parts.peek().is_some(),
            state: None,
            payload: part.to_vec(),
        })));
    }
    wire
}

async fn assert_accepted(mut client: Client, body: &[u8]) {
    let reply = client.read().await;
    let Some(Performative::Disposition(disposition)) = reply else {
        panic!("expected the message to be accepted, got {reply:?}");
    };
    assert_eq!(disposition.first, 1);
    assert_eq!(disposition.state, Some(DeliveryState::Accepted));
    assert!(client.stored().await == [body], "stored something else");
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
