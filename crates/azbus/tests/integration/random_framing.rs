//! Random message sizes, frame sizes, splits and interleavings across links, sessions and
//! connections. Every accepted message must come back once, in order and byte for byte.
//!
//! A case fails when no byte moves for ten seconds, however long it takes in total.
//! A failure names its seed and shows where each connection stood. `AZBUS_FRAMING_SEED=<seed>` repeats that case, and
//! `AZBUS_FRAMING_CASES=<count>` runs more, starting there or at 0.

use super::partial_frames::{attach, frame, message, queue};
use azbus::amqp_conn::{BrokerState, serve_connection};
use azbus::store::BrokerStore;
use azbus::wire::{QueueConfig, SequenceNumber, SubQueue};
use azbus_amqp::{
    AmqpMessage, Begin, DeliveryState, Detach, Disposition, Flow, Frame, MessageBody, Open,
    PROTOCOL_AMQP, Performative, Role, Transfer,
};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream, ReadBuf,
};
use tokio::sync::Notify;

const DEFAULT_CASES: u64 = 60;
const STALL: Duration = Duration::from_secs(10);
const QUEUES: [&str; 3] = ["q0", "q1", "q2"];
/// Above 256 KB, a message is stored in the background and its body in parts.
const MESSAGE_LIMIT: usize = 1536 * 1024;

/// What a case has done so far, to tell a slow one from a stuck one.
#[derive(Default)]
struct Progress {
    moved: AtomicU64,
    connections: Mutex<BTreeMap<String, String>>,
}

impl Progress {
    fn note(&self, connection: &str, side: &str, text: String) {
        let mut connections = self.connections.lock().expect("lock");
        connections.insert(format!("{connection}, {side}"), text);
    }
}

/// Counts every byte the client side of a pipe reads or writes.
struct Counted {
    pipe: DuplexStream,
    progress: Arc<Progress>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.pipe).poll_read(cx, buf);
        let read = buf.filled().len() - before;
        self.progress.moved.fetch_add(read as u64, Relaxed);
        result
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.pipe).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = result {
            self.progress.moved.fetch_add(written as u64, Relaxed);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.pipe).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.pipe).poll_shutdown(cx)
    }
}

/// The frame without its content, for the report.
fn describe(channel: u16, performative: &Performative) -> String {
    let text = match performative {
        Performative::Transfer(part) => format!(
            "transfer handle={} id={:?} more={} bytes={}",
            part.handle,
            part.delivery_id,
            part.more,
            part.payload.len()
        ),
        other => format!("{other:?}").chars().take(200).collect(),
    };
    format!("channel {channel}: {text}")
}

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

    /// Now and then a pipe of a few bytes, which splits everything everywhere.
    fn pipe(&mut self, tiny: bool) -> usize {
        if tiny {
            self.range(1, 16)
        } else {
            self.range(64, 70_000)
        }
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
            8 if self.chance(30) => self.range(0, MESSAGE_LIMIT),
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
    frames: VecDeque<Outgoing>,
}

/// One frame, and the channel whose window it uses if it is a transfer.
struct Outgoing {
    transfer_on: Option<u16>,
    wire: Vec<u8>,
}

/// Everything one connection sends, and what must come of it.
#[derive(Default)]
struct Plan {
    frames: Vec<Outgoing>,
    /// Ids that must be accepted, by channel.
    replies: BTreeSet<(u16, u32)>,
    detaches: usize,
    /// Bodies per queue, one list for each link so that order can be checked.
    stored: Vec<(&'static str, Vec<Vec<u8>>)>,
}

impl Plan {
    fn push(&mut self, channel: u16, performative: &Performative) {
        self.frames.push(Outgoing {
            transfer_on: None,
            wire: on_channel(channel, performative),
        });
    }
}

/// How many transfers each session may send in total, as its last flow allows.
#[derive(Default)]
struct Windows {
    limits: Mutex<BTreeMap<u16, u32>>,
    renewed: Notify,
}

impl Windows {
    fn renew(&self, channel: u16, limit: u32) {
        self.limits.lock().expect("lock").insert(channel, limit);
        self.renewed.notify_one();
    }

    fn allows(&self, channel: u16, sent: u32) -> bool {
        let limits = self.limits.lock().expect("lock");
        limits.get(&channel).is_some_and(|limit| sent < *limit)
    }
}

fn on_channel(channel: u16, performative: &Performative) -> Vec<u8> {
    let frame = Frame::amqp(channel, performative.encode());
    frame.encode().expect("frame")
}

fn plan_connection(random: &mut Random, connection: usize, frame_size: usize, tiny: bool) -> Plan {
    let mut plan = Plan::default();
    let mut senders = Vec::new();
    for channel in 0..u16::try_from(random.range(1, 3)).expect("fits") {
        plan.push(
            channel,
            &Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 5000,
                outgoing_window: 5000,
                handle_max: 16,
            }),
        );
        let mut next_id = 0;
        for handle in 0..u32::try_from(random.range(1, 3)).expect("fits") {
            let target = QUEUES[random.range(0, QUEUES.len() - 1)];
            plan.push(channel, &attach(handle, Role::Sender, target));
            let transfer = |wire| Outgoing {
                transfer_on: Some(channel),
                wire,
            };
            let (mut frames, mut bodies) = (VecDeque::new(), Vec::new());
            for number in 0..random.range(1, 5) {
                let id = next_id;
                next_id += 1;
                let length = if tiny {
                    // Small messages, or a case would take minutes.
                    random.range(0, 900)
                } else {
                    random.body_length(frame_size)
                };
                let name = format!("<{connection}.{channel}.{handle}.{number}>");
                let body = random.body(&name, length);
                let settled = random.chance(20);
                let fate = random.range(1, 100);
                let parts = split(random, frame_size, channel, handle, id, settled, &body);
                if fate <= 10 && parts.len() > 1 {
                    // Cancelled partway: never stored, no reply.
                    let kept = random.range(1, parts.len() - 1);
                    frames.extend(parts.into_iter().take(kept).map(transfer));
                    frames.push_back(transfer(on_channel(channel, &aborted(handle, id))));
                } else if fate <= 15 && parts.len() > 1 {
                    // The link closes partway and sends nothing more.
                    let kept = random.range(1, parts.len() - 1);
                    frames.extend(parts.into_iter().take(kept).map(transfer));
                    let detach = Performative::Detach(Detach {
                        handle,
                        closed: true,
                        error: None,
                    });
                    frames.push_back(Outgoing {
                        transfer_on: None,
                        wire: on_channel(channel, &detach),
                    });
                    plan.detaches += 1;
                    break;
                } else {
                    frames.extend(parts.into_iter().map(transfer));
                    bodies.push(body);
                    if !settled {
                        plan.replies.insert((channel, id));
                    }
                }
            }
            plan.stored.push((target, bodies));
            senders.push(Sender { channel, frames });
        }
    }
    // Links take turns at random; frames of one link stay in order.
    while !senders.is_empty() {
        let turn = random.range(0, senders.len() - 1);
        match senders[turn].frames.pop_front() {
            Some(frame) => plan.frames.push(frame),
            None => {
                let done = senders.swap_remove(turn);
                debug_assert!(done.frames.is_empty(), "channel {}", done.channel);
            }
        }
        if random.chance(5) {
            // An empty frame is a heartbeat.
            plan.frames.push(Outgoing {
                transfer_on: None,
                wire: Frame::amqp(0, Vec::new()).encode().expect("frame"),
            });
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

async fn run_sender(
    mut random: Random,
    connection: usize,
    broker: BrokerState,
    progress: Arc<Progress>,
) -> Plan {
    let name = format!("sender {connection}");
    let tiny = random.chance(15);
    let frame_size = if tiny { 512 } else { random.frame_size() };
    let plan = plan_connection(&mut random, connection, frame_size, tiny);
    let pipe = random.pipe(tiny);
    let total: usize = plan.frames.iter().map(|frame| frame.wire.len()).sum();
    let shape = format!("pipe={pipe} frame={frame_size} bytes={total}");
    progress.note(&name, "shape", shape);
    let (io, server) = tokio::io::duplex(pipe);
    let io = Counted {
        pipe: io,
        progress: progress.clone(),
    };
    let served = exec::spawn(serve_connection(server, broker.clone()));
    let (mut read, mut write) = tokio::io::split(io);
    let windows = Windows::default();

    let replies = async {
        read.read_exact(&mut [0; 8]).await.expect("header");
        let (mut waiting, mut detaches) = (plan.replies.clone(), plan.detaches);
        while !waiting.is_empty() || detaches > 0 {
            let (channel, received) = read_frame(&mut read, frame_size).await;
            let text = format!(
                "{}; {} replies missing",
                describe(channel, &received),
                waiting.len()
            );
            progress.note(&name, "last received", text);
            match (channel, received) {
                (channel, Performative::Disposition(done)) => {
                    assert_eq!(done.state, Some(DeliveryState::Accepted));
                    for id in done.first..=done.last.unwrap_or(done.first) {
                        assert!(waiting.remove(&(channel, id)), "unexpected reply to {id}");
                    }
                }
                (channel, Performative::Begin(begin)) => {
                    windows.renew(channel, begin.incoming_window)
                }
                (channel, Performative::Flow(flow)) => {
                    let next = flow.next_incoming_id.expect("id");
                    windows.renew(channel, next + flow.incoming_window);
                }
                (_, Performative::Detach(detach)) => {
                    assert_eq!(detach.error, None);
                    detaches -= 1;
                }
                _ => {}
            }
        }
        // Everything before the close is handled once the close is answered.
        loop {
            match read_frame(&mut read, frame_size).await {
                (_, Performative::Close { .. }) => break,
                (channel, Performative::Flow(flow)) => {
                    let next = flow.next_incoming_id.expect("id");
                    windows.renew(channel, next + flow.incoming_window);
                }
                _ => {}
            }
        }
    };
    let requests = async {
        let mut wire = open(frame_size);
        let mut sent = BTreeMap::new();
        for frame in &plan.frames {
            if let Some(channel) = frame.transfer_on {
                let sent = sent.entry(channel).or_insert(0);
                while !windows.allows(channel, *sent) {
                    let ready = std::mem::take(&mut wire);
                    write_in_pieces(&mut write, &ready, &mut random, &broker).await;
                    if !windows.allows(channel, *sent) {
                        let text = format!("channel {channel} after {sent} transfers");
                        progress.note(&name, "waiting for window", text);
                        windows.renewed.notified().await;
                    }
                }
                *sent += 1;
            }
            wire.extend_from_slice(&frame.wire);
        }
        wire.extend(on_channel(0, &Performative::Close { error: None }));
        write_in_pieces(&mut write, &wire, &mut random, &broker).await;
        let text = format!("everything, transfers by channel {sent:?}");
        progress.note(&name, "sent", text);
    };
    tokio::join!(replies, requests);
    assert_eq!(served.await.expect("task"), Ok(()));
    plan
}

/// Receives and completes `count` messages with a random frame size and credit.
async fn receive_all(
    random: &mut Random,
    name: &str,
    (count, total): (usize, usize),
    broker: &BrokerState,
    progress: &Arc<Progress>,
) -> Vec<Vec<u8>> {
    let label = format!("receiver of {name}");
    let tiny = total < 20_000 && random.chance(50);
    let frame_size = random.frame_size();
    let pipe = random.pipe(tiny);
    let shape = format!("pipe={pipe} frame={frame_size} messages={count} bytes={total}");
    progress.note(&label, "shape", shape);
    let (io, server) = tokio::io::duplex(pipe);
    let io = Counted {
        pipe: io,
        progress: progress.clone(),
    };
    let served = exec::spawn(serve_connection(server, broker.clone()));
    let mut wire = open(frame_size);
    let mut window = ClientWindow {
        size: [1, 3, 50, 5000][random.range(0, 3)],
        left: 0,
        seen: 0,
    };
    window.left = window.size;
    let begin = Performative::Begin(Begin {
        remote_channel: None,
        next_outgoing_id: 0,
        incoming_window: window.size,
        outgoing_window: 5000,
        handle_max: 16,
    });
    wire.extend(on_channel(0, &begin));
    let mut receiver = attach(0, Role::Receiver, name);
    let delete = random.chance(30);
    if delete && let Performative::Attach(receiver) = &mut receiver {
        // Receive-and-delete: Azbus settles, and the client only renews its credit.
        receiver.snd_settle_mode = Some(1);
    }
    wire.extend(on_channel(0, &receiver));
    let batch = u32::try_from(random.range(1, 9)).expect("fits");
    wire.extend(on_channel(
        0,
        &Performative::Flow(window.flow(Some((0, 0, batch)))),
    ));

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
            let Some((id, settled, body)) =
                read_delivery(&mut read, frame_size, &mut window, &requests).await
            else {
                continue;
            };
            assert_eq!(settled, delete);
            bodies.push(body);
            let left = batch - u32::try_from(bodies.len()).expect("fits") % batch;
            let text = format!("delivery {id}, {} of {count}, credit {left}", bodies.len());
            progress.note(&label, "last received", text);
            let mut reply = Vec::new();
            if !delete {
                let accepted = Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: id,
                    last: None,
                    settled: true,
                    state: Some(DeliveryState::Accepted),
                });
                reply.extend(on_channel(0, &accepted));
            }
            let received = u32::try_from(bodies.len()).expect("fits");
            if received.is_multiple_of(batch) {
                reply.extend(on_channel(
                    0,
                    &Performative::Flow(window.flow(Some((0, received, batch)))),
                ));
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

/// How many more transfer frames the receiver takes. Once that is used up, it asks for a flow
/// and renews only after the answer. A transfer before the answer is one too many.
struct ClientWindow {
    size: u32,
    left: u32,
    seen: u32,
}

type Requests = tokio::sync::mpsc::UnboundedSender<Vec<u8>>;

impl ClientWindow {
    fn flow(&self, link: Option<(u32, u32, u32)>) -> Flow {
        Flow {
            next_incoming_id: Some(1 + self.seen),
            incoming_window: self.left,
            next_outgoing_id: 0,
            outgoing_window: 5000,
            handle: link.map(|(handle, _, _)| handle),
            delivery_count: link.map(|(_, count, _)| count),
            link_credit: link.map(|(_, _, credit)| credit),
            available: None,
            drain: false,
            echo: false,
        }
    }

    /// The next transfer, or `None` for a frame that is neither a transfer nor a flow.
    async fn transfer(
        &mut self,
        io: &mut (impl AsyncRead + Unpin),
        frame_size: usize,
        requests: &Requests,
    ) -> Option<Transfer> {
        loop {
            match read_frame(io, frame_size).await.1 {
                Performative::Flow(answer) => {
                    assert_eq!(answer.next_outgoing_id, 1 + self.seen, "a frame is missing");
                    self.left = self.size;
                    self.send(self.flow(None), requests);
                }
                Performative::Transfer(transfer) => {
                    self.seen += 1;
                    self.left = self.left.checked_sub(1).expect("more frames than allowed");
                    if self.left == 0 {
                        let mut ask = self.flow(None);
                        ask.echo = true;
                        self.send(ask, requests);
                    }
                    return Some(transfer);
                }
                _ => return None,
            }
        }
    }

    fn send(&self, flow: Flow, requests: &Requests) {
        let wire = on_channel(0, &Performative::Flow(flow));
        requests.send(wire).expect("writer");
    }
}

/// One whole delivery with its id and whether it is settled, or `None` for any other frame.
async fn read_delivery(
    io: &mut (impl AsyncRead + Unpin),
    frame_size: usize,
    window: &mut ClientWindow,
    requests: &Requests,
) -> Option<(u32, bool, Vec<u8>)> {
    let mut part = window.transfer(io, frame_size, requests).await?;
    let id = part.delivery_id.expect("the first frame has an id");
    let settled = part.settled;
    let mut payload = std::mem::take(&mut part.payload);
    while part.more {
        let next = window.transfer(io, frame_size, requests).await;
        let next = next.expect("a delivery was interrupted");
        assert!(next.delivery_id.is_none_or(|other| other == id));
        payload.extend_from_slice(&next.payload);
        part = next;
    }
    let MessageBody::Data(data) = AmqpMessage::decode(&payload).expect("message").body else {
        panic!("expected a data body");
    };
    Some((id, settled, data.concat()))
}

async fn run_case(seed: u64, store: BrokerStore, progress: Arc<Progress>) {
    let mut random = Random(seed);
    let broker =
        BrokerState::new(store.clone(), "random-framing").with_max_message_size(MESSAGE_LIMIT);
    let senders: Vec<_> = (0..random.range(1, 3))
        .map(|connection| {
            let random = Random(random.next());
            exec::spawn(run_sender(
                random,
                connection,
                broker.clone(),
                progress.clone(),
            ))
        })
        .collect();
    let mut expected: BTreeMap<&str, Vec<Vec<Vec<u8>>>> = BTreeMap::new();
    for sender in senders {
        for (name, bodies) in sender.await.expect("sender").stored {
            expected.entry(name).or_default().push(bodies);
        }
    }
    for (name, links) in expected {
        let bodies = || links.iter().flatten();
        let size = (bodies().count(), bodies().map(Vec::len).sum());
        let mut received = receive_all(&mut random, name, size, &broker, &progress).await;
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
    let first = number("AZBUS_FRAMING_SEED");
    let default = if first.is_some() { 1 } else { DEFAULT_CASES };
    let count = number("AZBUS_FRAMING_CASES").unwrap_or(default);
    let first = first.unwrap_or(0);
    let seeds = first..first + count;
    println!("{count} cases from seed {first}");
    block_on_with(&BootOptions::new("azbus-random-framing"), |_| async {
        // One store for every case, as in a server: a store that is dropped but not closed keeps
        // its thread and its memory. Each case leaves the queues empty.
        let store = BrokerStore::open(Location::Memory, Arc::new(SystemClock), exec::spawner())
            .await
            .expect("store");
        for name in QUEUES {
            store
                .ensure_queue(QueueConfig::new(queue(name)))
                .await
                .expect("queue");
        }
        for seed in seeds {
            let progress = Arc::new(Progress::default());
            let mut case = pin!(exec::spawn(run_case(seed, store.clone(), progress.clone())));
            let mut moved = 0;
            let failure = loop {
                match tokio::time::timeout(STALL, &mut case).await {
                    Ok(Ok(())) => break None,
                    Ok(Err(error)) => break Some(error.to_string()),
                    Err(_) => {
                        let now = progress.moved.load(Relaxed);
                        if now == moved {
                            break Some(format!("no byte moved for {STALL:?}"));
                        }
                        moved = now;
                    }
                }
            };
            if let Some(failure) = failure {
                let connections = progress.connections.lock().expect("lock").clone();
                panic!("{failure}; repeat with AZBUS_FRAMING_SEED={seed}\n{connections:#?}");
            }
        }
    })
    .expect("arty boot");
}
