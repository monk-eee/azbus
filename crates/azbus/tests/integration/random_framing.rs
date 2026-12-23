//! Random message sizes, frame sizes, splits and interleavings across links, sessions and
//! connections. Every accepted message must come back once, in order and byte for byte.
//!
//! A failure names its seed. `AZBUS_FRAMING_SEED=<seed>` repeats that case, and
//! `AZBUS_FRAMING_CASES=<count>` runs more than the default.

use super::partial_frames::{attach, credit, frame, message, queue};
use azbus::amqp_conn::{BrokerState, serve_connection};
use azbus::store::BrokerStore;
use azbus::wire::{QueueConfig, SequenceNumber, SubQueue};
use azbus_amqp::{
    AmqpMessage, Begin, DeliveryState, Detach, Disposition, Frame, MessageBody, Open,
    PROTOCOL_AMQP, Performative, Role, Transfer,
};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

const DEFAULT_CASES: u64 = 40;
const QUEUES: [&str; 3] = ["q0", "q1", "q2"];
const MESSAGE_LIMIT: usize = 256 * 1024;

/// SplitMix64: small, and the same on every platform.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `low..=high`.
    fn range(&mut self, low: usize, high: usize) -> usize {
        low + usize::try_from(self.next() % (high - low + 1) as u64).expect("fits")
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.range(1, 100) <= percent
    }

    fn frame_size(&mut self) -> usize {
        match self.range(0, 3) {
            0 => self.range(512, 700),
            1 => 65_536,
            _ => self.range(512, 262_144),
        }
    }

    /// Mostly small, often next to a frame or message limit.
    fn body_length(&mut self, frame_size: usize) -> usize {
        match self.range(0, 9) {
            0..=4 => self.range(0, 2000),
            5 | 6 => (frame_size * self.range(1, 3) + self.range(0, 80)).saturating_sub(60),
            7 => 65_536 + self.range(0, 80) - 60,
            _ => self.range(0, 200_000),
        }
        .min(MESSAGE_LIMIT - 200)
    }

    /// Bytes that name the message, then noise that often looks like AMQP frames.
    fn body(&mut self, name: &str, length: usize) -> Vec<u8> {
        let decoy = frame(&Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: None,
            delivery_tag: None,
            message_format: 0,
            settled: true,
            more: false,
            state: None,
            aborted: false,
            payload: message(b"decoy"),
        }));
        let mut body = name.as_bytes().to_vec();
        while body.len() < length {
            if self.chance(30) {
                body.extend_from_slice(&decoy);
            } else {
                body.extend_from_slice(&self.next().to_le_bytes());
            }
        }
        body.truncate(length.max(name.len()));
        body
    }
}

/// What one sender link still has to put on the wire.
struct Sender {
    channel: u16,
    handle: u32,
    frames: VecDeque<Vec<u8>>,
}

/// Everything one connection sends, and what must come of it.
#[derive(Default)]
struct Plan {
    wire: Vec<u8>,
    /// Ids that must be accepted, by channel.
    replies: BTreeSet<(u16, u32)>,
    detaches: usize,
    /// Bodies per queue, one list for each link so that order can be checked.
    stored: Vec<(&'static str, Vec<Vec<u8>>)>,
}

fn on_channel(channel: u16, performative: &Performative) -> Vec<u8> {
    let frame = Frame::amqp(channel, performative.encode());
    frame.encode().expect("frame")
}

fn plan_connection(random: &mut Random, connection: usize, frame_size: usize) -> Plan {
    let mut plan = Plan::default();
    let mut senders = Vec::new();
    for channel in 0..u16::try_from(random.range(1, 3)).expect("fits") {
        plan.wire.extend(on_channel(
            channel,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 5000,
                outgoing_window: 5000,
                handle_max: 16,
            }),
        ));
        let mut next_id = 0;
        for handle in 0..u32::try_from(random.range(1, 3)).expect("fits") {
            let target = QUEUES[random.range(0, QUEUES.len() - 1)];
            plan.wire
                .extend(on_channel(channel, &attach(handle, Role::Sender, target)));
            let (mut frames, mut bodies) = (VecDeque::new(), Vec::new());
            for number in 0..random.range(1, 5) {
                let id = next_id;
                next_id += 1;
                let length = random.body_length(frame_size);
                let name = format!("<{connection}.{channel}.{handle}.{number}>");
                let body = random.body(&name, length);
                let settled = random.chance(20);
                let fate = random.range(1, 100);
                let parts = split(random, frame_size, channel, handle, id, settled, &body);
                if fate <= 10 && parts.len() > 1 {
                    // Cancelled partway: never stored, no reply.
                    let kept = random.range(1, parts.len() - 1);
                    frames.extend(parts.into_iter().take(kept));
                    frames.push_back(on_channel(channel, &aborted(handle, id)));
                } else if fate <= 15 && parts.len() > 1 {
                    // The link closes partway and sends nothing more.
                    let kept = random.range(1, parts.len() - 1);
                    frames.extend(parts.into_iter().take(kept));
                    let detach = Performative::Detach(Detach {
                        handle,
                        closed: true,
                        error: None,
                    });
                    frames.push_back(on_channel(channel, &detach));
                    plan.detaches += 1;
                    break;
                } else {
                    frames.extend(parts);
                    bodies.push(body);
                    if !settled {
                        plan.replies.insert((channel, id));
                    }
                }
            }
            plan.stored.push((target, bodies));
            senders.push(Sender {
                channel,
                handle,
                frames,
            });
        }
    }
    // Links take turns at random; frames of one link stay in order.
    while !senders.is_empty() {
        let turn = random.range(0, senders.len() - 1);
        match senders[turn].frames.pop_front() {
            Some(frame) => plan.wire.extend(frame),
            None => {
                let done = senders.swap_remove(turn);
                debug_assert!(done.frames.is_empty(), "{}/{}", done.channel, done.handle);
            }
        }
        if random.chance(5) {
            // An empty frame is a heartbeat.
            plan.wire
                .extend(Frame::amqp(0, Vec::new()).encode().expect("frame"));
        }
    }
    plan
}

fn split(
    random: &mut Random,
    frame_size: usize,
    channel: u16,
    handle: u32,
    id: u32,
    settled: bool,
    body: &[u8],
) -> Vec<Vec<u8>> {
    let encoded = message(body);
    let room = frame_size - 60;
    let mut frames = Vec::new();
    let mut rest = encoded.as_slice();
    loop {
        // Sometimes shorter than allowed, sometimes empty.
        let wanted = if random.chance(20) {
            random.range(0, room)
        } else {
            room
        };
        let (part, next) = rest.split_at(wanted.min(rest.len()));
        rest = next;
        let first = frames.is_empty();
        frames.push(on_channel(
            channel,
            &Performative::Transfer(Transfer {
                handle,
                // Both are optional after the first frame.
                delivery_id: (first || random.chance(50)).then_some(id),
                delivery_tag: first.then(|| id.to_be_bytes().to_vec()),
                message_format: 0,
                settled,
                more: !rest.is_empty(),
                state: None,
                aborted: false,
                payload: part.to_vec(),
            }),
        ));
        if rest.is_empty() {
            return frames;
        }
    }
}

fn aborted(handle: u32, id: u32) -> Performative {
    Performative::Transfer(Transfer {
        handle,
        delivery_id: Some(id),
        delivery_tag: None,
        message_format: 0,
        settled: false,
        more: false,
        state: None,
        aborted: true,
        payload: b"must be ignored".to_vec(),
    })
}

fn open(frame_size: usize) -> Vec<u8> {
    let mut wire = PROTOCOL_AMQP.to_vec();
    wire.extend(on_channel(
        0,
        &Performative::Open(Open {
            container_id: "random".to_owned(),
            hostname: None,
            max_frame_size: u32::try_from(frame_size).expect("fits"),
            channel_max: 16,
            idle_timeout_ms: None,
        }),
    ));
    wire
}

/// Reads one non-empty frame and checks it against the announced maximum size.
async fn read_frame(io: &mut (impl AsyncRead + Unpin), limit: usize) -> (u16, Performative) {
    loop {
        let mut header = [0; 8];
        io.read_exact(&mut header).await.expect("connection closed");
        let limit = u32::try_from(limit).expect("fits");
        let size = Frame::validate_header_size(header, limit).expect("frame too large");
        let mut body = vec![0; size - 8];
        io.read_exact(&mut body).await.expect("connection closed");
        let frame = Frame::decode_parts(header, &body, limit).expect("frame");
        if !frame.body.is_empty() {
            let performative = Performative::decode(&frame.body).expect("performative");
            return (frame.channel, performative);
        }
    }
}

async fn write_in_pieces(
    io: &mut (impl AsyncWrite + Unpin),
    wire: &[u8],
    random: &mut Random,
    broker: &BrokerState,
) {
    let largest = [7, 900, 70_000][random.range(0, 2)];
    let mut rest = wire;
    while !rest.is_empty() {
        // Tiny pieces for a while, then larger ones, so that a case stays quick.
        let most = if rest.len() > 20_000 {
            largest.max(900)
        } else {
            largest
        };
        let (piece, next) = rest.split_at(random.range(1, most).min(rest.len()));
        io.write_all(piece).await.expect("connection closed");
        rest = next;
        if random.chance(30) {
            broker.notify_waiters();
        }
        if random.chance(10) {
            tokio::task::yield_now().await;
        }
    }
}

async fn run_sender(mut random: Random, connection: usize, broker: BrokerState) -> Plan {
    let frame_size = random.frame_size();
    let plan = plan_connection(&mut random, connection, frame_size);
    let (io, server) = tokio::io::duplex(random.range(1, 70_000));
    let served = exec::spawn(serve_connection(server, broker.clone()));
    let (mut read, mut write) = tokio::io::split(io);
    let wire = [open(frame_size), plan.wire.clone()].concat();

    let replies = async {
        read.read_exact(&mut [0; 8]).await.expect("header");
        let (mut waiting, mut detaches) = (plan.replies.clone(), plan.detaches);
        while !waiting.is_empty() || detaches > 0 {
            match read_frame(&mut read, frame_size).await {
                (channel, Performative::Disposition(done)) => {
                    assert_eq!(done.state, Some(DeliveryState::Accepted));
                    for id in done.first..=done.last.unwrap_or(done.first) {
                        assert!(waiting.remove(&(channel, id)), "unexpected reply to {id}");
                    }
                }
                (_, Performative::Detach(detach)) => {
                    assert_eq!(detach.error, None);
                    detaches -= 1;
                }
                _ => {}
            }
        }
        // Everything before the close is handled once the close is answered.
        while !matches!(
            read_frame(&mut read, frame_size).await.1,
            Performative::Close { .. }
        ) {}
    };
    let requests = async {
        write_in_pieces(&mut write, &wire, &mut random, &broker).await;
        let close = on_channel(0, &Performative::Close { error: None });
        write.write_all(&close).await.expect("close");
    };
    tokio::join!(replies, requests);
    assert_eq!(served.await.expect("task"), Ok(()));
    plan
}

/// Receives and completes `count` messages with a random frame size and credit.
async fn receive_all(
    random: &mut Random,
    name: &str,
    count: usize,
    broker: &BrokerState,
) -> Vec<Vec<u8>> {
    let frame_size = random.frame_size();
    let (io, server) = tokio::io::duplex(random.range(1, 70_000));
    let served = exec::spawn(serve_connection(server, broker.clone()));
    let mut wire = open(frame_size);
    let begin = Performative::Begin(Begin {
        remote_channel: None,
        next_outgoing_id: 0,
        incoming_window: 1_000_000,
        outgoing_window: 5000,
        handle_max: 16,
    });
    wire.extend(on_channel(0, &begin));
    wire.extend(on_channel(0, &attach(0, Role::Receiver, name)));
    let batch = u32::try_from(random.range(1, 9)).expect("fits");
    wire.extend(on_channel(0, &credit(0, batch)));

    let (mut read, mut write) = tokio::io::split(io);
    // Write while reading, as clients do: either side may have a full pipe.
    let (requests, mut queued) = tokio::sync::mpsc::unbounded_channel();
    requests.send(wire).expect("writer");
    let mut pieces = Random(random.next());
    let writing = async {
        while let Some(wire) = queued.recv().await {
            write_in_pieces(&mut write, &wire, &mut pieces, broker).await;
        }
    };
    let reading = async move {
        read.read_exact(&mut [0; 8]).await.expect("header");
        let mut bodies = Vec::new();
        while bodies.len() < count {
            let Some((id, body)) = read_delivery(&mut read, frame_size).await else {
                continue;
            };
            bodies.push(body);
            let mut reply = on_channel(
                0,
                &Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: id,
                    last: None,
                    settled: true,
                    state: Some(DeliveryState::Accepted),
                }),
            );
            let received = u32::try_from(bodies.len()).expect("fits");
            if received.is_multiple_of(batch) {
                let Performative::Flow(mut flow) = credit(0, batch) else {
                    unreachable!()
                };
                flow.delivery_count = Some(received);
                reply.extend(on_channel(0, &Performative::Flow(flow)));
            }
            requests.send(reply).expect("writer");
        }
        let close = on_channel(0, &Performative::Close { error: None });
        requests.send(close).expect("writer");
        while !matches!(
            read_frame(&mut read, frame_size).await.1,
            Performative::Close { .. }
        ) {}
        bodies
    };
    let (bodies, ()) = tokio::join!(reading, writing);
    assert_eq!(served.await.expect("task"), Ok(()));
    bodies
}

/// One whole delivery and its id, or `None` for any other frame.
async fn read_delivery(
    io: &mut (impl AsyncRead + Unpin),
    frame_size: usize,
) -> Option<(u32, Vec<u8>)> {
    let (_, Performative::Transfer(mut part)) = read_frame(io, frame_size).await else {
        return None;
    };
    let id = part.delivery_id.expect("the first frame has an id");
    let mut payload = std::mem::take(&mut part.payload);
    while part.more {
        let (_, Performative::Transfer(next)) = read_frame(io, frame_size).await else {
            panic!("a delivery was interrupted");
        };
        assert!(next.delivery_id.is_none_or(|other| other == id));
        payload.extend_from_slice(&next.payload);
        part = next;
    }
    let MessageBody::Data(data) = AmqpMessage::decode(&payload).expect("message").body else {
        panic!("expected a data body");
    };
    Some((id, data.concat()))
}

async fn run_case(seed: u64) {
    let mut random = Random(seed);
    let store = BrokerStore::open(Location::Memory, Arc::new(SystemClock), exec::spawner())
        .await
        .expect("store");
    for name in QUEUES {
        store
            .ensure_queue(QueueConfig::new(queue(name)))
            .await
            .expect("queue");
    }
    let broker = BrokerState::new(store.clone(), "random-framing");
    let senders: Vec<_> = (0..random.range(1, 3))
        .map(|connection| {
            let random = Random(random.next());
            exec::spawn(run_sender(random, connection, broker.clone()))
        })
        .collect();
    let mut expected: BTreeMap<&str, Vec<Vec<Vec<u8>>>> = BTreeMap::new();
    for sender in senders {
        for (name, bodies) in sender.await.expect("sender").stored {
            expected.entry(name).or_default().push(bodies);
        }
    }
    for (name, links) in expected {
        let count = links.iter().map(Vec::len).sum();
        let mut received = receive_all(&mut random, name, count, &broker).await;
        for link in links {
            // Messages of one link keep their order between those of other links.
            let mut from = 0;
            for body in link {
                let at = received[from..].iter().position(|other| *other == body);
                let at = from + at.expect("a message is missing, changed or out of order");
                received.remove(at);
                from = at;
            }
        }
        assert!(received.is_empty(), "{name} holds messages nobody sent");
        let left = store
            .peek(queue(name), SubQueue::Main, SequenceNumber(0), 1)
            .await;
        assert!(left.expect("peek").is_empty(), "{name} is not empty");
    }
}

#[test]
fn every_accepted_message_comes_back_whole() {
    let number = |name: &str| {
        std::env::var(name)
            .ok()
            .map(|value| value.parse::<u64>().expect("a number"))
    };
    let seeds: Vec<u64> = match number("AZBUS_FRAMING_SEED") {
        Some(seed) => vec![seed],
        None => (0..number("AZBUS_FRAMING_CASES").unwrap_or(DEFAULT_CASES)).collect(),
    };
    block_on_with(&BootOptions::new("azbus-random-framing"), |_| async {
        for seed in seeds {
            let case = exec::spawn(run_case(seed));
            let result = tokio::time::timeout(Duration::from_secs(60), case).await;
            assert!(
                matches!(result, Ok(Ok(()))),
                "failed or stuck; repeat with AZBUS_FRAMING_SEED={seed}: {:?}",
                result.map(|joined| joined.map_err(|error| error.to_string()))
            );
        }
    })
    .expect("arty boot");
}
