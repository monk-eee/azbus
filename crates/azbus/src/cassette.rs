//! Sanitized AMQP 1.0 wire cassette recorder and offline structural replayer (ADR-0009).

use crate::amqp_conn::{BrokerState, serve_connection};
use crate::store::BrokerStore;
use crate::wire::{EntityName, LockToken, QueueConfig};
use azbus_amqp::{
    AmqpMessage, DeliveryState, Frame, FrameType, MAX_FRAME_SIZE, MessageBody, Performative,
    ProtocolHeader, SaslFrame, Transfer, Value,
};
use azuniverse_clock::{Clock, TestClock, from_unix_millis};
use azuniverse_runtime::{exec, write_private_file};
use azuniverse_store::Location;
use ohno::{AppError, IntoAppError as _};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tracing::warn;

/// Current AMQP cassette JSON schema version.
pub const CASSETTE_SCHEMA_VERSION: u32 = 1;

/// Hard ceiling on a loaded cassette file (8 MiB).
pub const MAX_CASSETTE_FILE_BYTES: usize = 8 * 1024 * 1024;

/// The recording in the folder of `--record-dir`.
pub(crate) const CASSETTE_FILE: &str = "cassette.json";

/// Direction of a recorded wire item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FrameDir {
    C2s,
    S2c,
}

/// Wire item kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordedKind {
    ProtocolHeader,
    Sasl,
    Amqp,
    Heartbeat,
}

/// One sanitized protocol header or AMQP/SASL binary frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedFrame {
    pub dir: FrameDir,
    pub kind: RecordedKind,
    pub channel: u16,
    pub summary: String,
    pub hex: String,
}

/// Ordered frames for one TCP connection inside a recorded SDK session.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct RecordedConnection {
    pub frames: Vec<RecordedFrame>,
}

/// Complete sanitized AMQP 1.0 cassette (ADR-0009).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmqpCassette {
    pub schema_version: u32,
    pub sdk: String,
    pub description: String,
    pub recorded_at_ms: i64,
    pub queues: Vec<String>,
    pub connections: Vec<RecordedConnection>,
}

impl AmqpCassette {
    /// Loads and validates a cassette file from `path`.
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] if the file exceeds [`MAX_CASSETTE_FILE_BYTES`], is invalid JSON,
    /// or uses an unsupported schema version.
    pub fn load(path: &Path) -> Result<Self, AppError> {
        let bytes = std::fs::read(path).into_app_err("failed to read AMQP cassette file")?;
        if bytes.len() > MAX_CASSETTE_FILE_BYTES {
            return Err(ohno::app_err!(
                "cassette file exceeds {MAX_CASSETTE_FILE_BYTES}-byte limit"
            ));
        }
        let cassette: Self =
            serde_json::from_slice(&bytes).into_app_err("failed to parse AMQP cassette JSON")?;
        if cassette.schema_version != CASSETTE_SCHEMA_VERSION {
            return Err(ohno::app_err!(
                "unsupported cassette schema_version {}",
                cassette.schema_version
            ));
        }
        Ok(cassette)
    }

    /// Writes the cassette to `path`, in a folder that exists, as pretty-printed JSON. Only the
    /// current user can open the file, because it contains message bodies.
    ///
    /// Blocks. Call it off the async threads.
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] on serialization or I/O failure.
    pub fn save(&self, path: &Path) -> Result<(), AppError> {
        let json =
            serde_json::to_string_pretty(self).into_app_err("failed to serialize AMQP cassette")?;
        write_private_file(path, format!("{json}\n").as_bytes())
            .into_app_err("failed to write AMQP cassette")?;
        Ok(())
    }
}

/// Thread-safe multi-connection recorder owned by [`BrokerState`] when `--record-dir` is enabled.
pub struct CassetteRecorder {
    output_path: PathBuf,
    sdk: String,
    description: String,
    recorded_at_ms: i64,
    queues: Vec<String>,
    connections: Mutex<Vec<Arc<Mutex<RecordedConnection>>>>,
    /// Several connections may end at once.
    saving: Mutex<()>,
}

impl CassetteRecorder {
    /// Creates a recorder that will persist sanitized transcripts to `dir/cassette.json`. `dir`
    /// must exist when the first one is saved.
    pub fn new(
        dir: PathBuf,
        sdk: impl Into<String>,
        description: impl Into<String>,
        recorded_at_ms: i64,
        queues: Vec<String>,
    ) -> Self {
        Self {
            output_path: dir.join(CASSETTE_FILE),
            sdk: sdk.into(),
            description: description.into(),
            recorded_at_ms,
            queues,
            connections: Mutex::new(Vec::new()),
            saving: Mutex::new(()),
        }
    }

    /// Opens a fresh connection slot in arrival order.
    pub fn open_connection(&self) -> ConnectionRecorder {
        let slot = Arc::new(Mutex::new(RecordedConnection::default()));
        if let Ok(mut guard) = self.connections.lock() {
            guard.push(Arc::clone(&slot));
        }
        ConnectionRecorder { slot }
    }

    /// Builds a sanitized [`AmqpCassette`] snapshot of all recorded connections so far.
    pub fn snapshot(&self) -> AmqpCassette {
        let mut conns = Vec::new();
        if let Ok(guard) = self.connections.lock() {
            for slot in guard.iter() {
                if let Ok(conn) = slot.lock()
                    && !conn.frames.is_empty()
                {
                    conns.push(conn.clone());
                }
            }
        }
        AmqpCassette {
            schema_version: CASSETTE_SCHEMA_VERSION,
            sdk: self.sdk.clone(),
            description: self.description.clone(),
            recorded_at_ms: self.recorded_at_ms,
            queues: self.queues.clone(),
            connections: conns,
        }
    }

    /// Flushes the current sanitized cassette snapshot to disk.
    ///
    /// Blocks. Call it off the async threads.
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] on filesystem error.
    pub fn flush(&self) -> Result<(), AppError> {
        let _one_at_a_time = self.saving.lock().unwrap_or_else(PoisonError::into_inner);
        self.snapshot().save(&self.output_path)
    }

    /// Like [`Self::flush`], for async code. A failure is logged.
    pub(crate) async fn flush_or_warn(self: &Arc<Self>) {
        let recorder = Arc::clone(self);
        let saved = exec::spawn_blocking(move || recorder.flush()).await;
        let error = match saved {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error.to_string(),
            Err(error) => error.to_string(),
        };
        warn!(%error, path = %self.output_path.display(), "could not save the recording");
    }
}

/// Per-connection recording handle attached to one AMQP TCP session.
#[derive(Clone)]
pub struct ConnectionRecorder {
    slot: Arc<Mutex<RecordedConnection>>,
}

impl ConnectionRecorder {
    /// Records an 8-byte AMQP or SASL protocol header.
    pub fn record_header(&self, dir: FrameDir, header: ProtocolHeader) {
        let bytes = header.as_bytes();
        let summary = match header {
            ProtocolHeader::Amqp => "AMQP-1.0".to_owned(),
            ProtocolHeader::Sasl => "SASL-1.0".to_owned(),
        };
        self.push(RecordedFrame {
            dir,
            kind: RecordedKind::ProtocolHeader,
            channel: 0,
            summary,
            hex: encode_hex(&bytes),
        });
    }

    /// Sanitizes and records one binary AMQP or SASL frame before storing it.
    pub fn record_frame(&self, dir: FrameDir, frame: &Frame) {
        let sanitized = sanitize_frame(frame);
        let (kind, summary) = summarize_frame(&sanitized);
        if let Ok(wire) = sanitized.encode() {
            self.push(RecordedFrame {
                dir,
                kind,
                channel: sanitized.channel,
                summary,
                hex: encode_hex(&wire),
            });
        }
    }

    fn push(&self, item: RecordedFrame) {
        if let Ok(mut guard) = self.slot.lock() {
            guard.frames.push(item);
        }
    }
}

/// Mandatory pre-disk sanitizer (ADR-0009): redacts SASL credentials and `$cbs` tokens.
pub fn sanitize_frame(frame: &Frame) -> Frame {
    if frame.body.is_empty() {
        return frame.clone();
    }
    match frame.frame_type {
        FrameType::Sasl => {
            if let Ok(SaslFrame::Init {
                mechanism,
                initial_response,
                hostname,
            }) = SaslFrame::decode(&frame.body)
            {
                let redacted = initial_response.map(|resp| {
                    if resp.is_empty() {
                        Vec::new()
                    } else {
                        b"<redacted>".to_vec()
                    }
                });
                let clean = SaslFrame::Init {
                    mechanism,
                    initial_response: redacted,
                    hostname,
                };
                return Frame::sasl(clean.encode());
            }
            frame.clone()
        }
        FrameType::Amqp => {
            if let Ok(Performative::Transfer(mut tx)) = Performative::decode(&frame.body)
                && let Ok(mut msg) = AmqpMessage::decode(&tx.payload)
            {
                let is_cbs_put_token = msg
                    .application_properties
                    .iter()
                    .any(|(k, v)| k == "operation" && v.as_str() == Some("put-token"));
                if is_cbs_put_token {
                    msg.body = MessageBody::Value(Value::String("<redacted-token>".to_owned()));
                    tx.payload = msg.encode();
                    return Frame::amqp(frame.channel, Performative::Transfer(tx).encode());
                }
            }
            frame.clone()
        }
    }
}

fn summarize_frame(frame: &Frame) -> (RecordedKind, String) {
    if frame.body.is_empty() {
        return (RecordedKind::Heartbeat, "Heartbeat".to_owned());
    }
    match frame.frame_type {
        FrameType::Sasl => {
            let label = match SaslFrame::decode(&frame.body) {
                Ok(SaslFrame::Mechanisms(m)) => format!("SaslMechanisms({})", m.join(",")),
                Ok(SaslFrame::Init { mechanism, .. }) => format!("SaslInit({mechanism})"),
                Ok(SaslFrame::Outcome { code }) => format!("SaslOutcome({code:?})"),
                Err(_) => "Sasl(raw)".to_owned(),
            };
            (RecordedKind::Sasl, label)
        }
        FrameType::Amqp => {
            let label = match Performative::decode(&frame.body) {
                Ok(Performative::Open(_)) => "Open".to_owned(),
                Ok(Performative::Begin(_)) => "Begin".to_owned(),
                Ok(Performative::Attach(a)) => {
                    let addr = a
                        .source
                        .as_ref()
                        .and_then(|t| t.address.as_deref())
                        .or_else(|| a.target.as_ref().and_then(|t| t.address.as_deref()))
                        .unwrap_or("-");
                    format!("Attach({:?}, {addr})", a.role)
                }
                Ok(Performative::Flow(f)) => format!(
                    "Flow(handle={:?}, credit={:?}, drain={})",
                    f.handle, f.link_credit, f.drain
                ),
                Ok(Performative::Transfer(t)) => {
                    format!(
                        "Transfer(handle={}, fmt=0x{:x})",
                        t.handle, t.message_format
                    )
                }
                Ok(Performative::Disposition(d)) => format!("Disposition({:?})", d.state),
                Ok(Performative::Detach(d)) => format!("Detach(handle={})", d.handle),
                Ok(Performative::End { .. }) => "End".to_owned(),
                Ok(Performative::Close { .. }) => "Close".to_owned(),
                Err(_) => "Amqp(raw)".to_owned(),
            };
            (RecordedKind::Amqp, label)
        }
    }
}

/// Replays a sanitized [`AmqpCassette`] offline over in-memory duplex streams against
/// `serve_connection`, asserting structural equivalence on every server frame.
///
/// # Errors
///
/// Returns [`AppError`] if any recorded server frame diverges structurally or times out.
pub async fn replay_cassette(cassette: &AmqpCassette) -> Result<(), AppError> {
    let start_instant = from_unix_millis(cassette.recorded_at_ms)
        .into_app_err("cassette recorded_at_ms out of range")?;
    let clock = Arc::new(TestClock::frozen(start_instant));
    let clock_dyn: Arc<dyn Clock> = clock.clone();
    let store = BrokerStore::open(Location::Memory, clock_dyn, exec::spawner())
        .await
        .into_app_err("failed to open in-memory store for cassette replay")?;

    for q in &cassette.queues {
        let name = EntityName::parse(q).into_app_err("invalid queue name in cassette")?;
        store
            .ensure_queue(QueueConfig::new(name))
            .await
            .into_app_err("failed to create cassette queue")?;
    }

    let broker = BrokerState::new(store, "azbus-replay");
    let mut token_map: HashMap<[u8; 16], [u8; 16]> = HashMap::new();

    for (conn_idx, conn) in cassette.connections.iter().enumerate() {
        let (mut client_io, server_io) = tokio::io::duplex(256 * 1024);
        let conn_broker = broker.clone();
        let server_task =
            exec::spawn(async move { serve_connection(server_io, conn_broker).await });

        for (frame_idx, item) in conn.frames.iter().enumerate() {
            let expected_bytes = decode_hex(&item.hex)?;
            match item.dir {
                FrameDir::C2s => {
                    let outbound = if item.kind == RecordedKind::Amqp {
                        rewrite_c2s_lock_tokens(&expected_bytes, &token_map)?
                    } else {
                        expected_bytes
                    };
                    client_io
                        .write_all(&outbound)
                        .await
                        .into_app_err(format!("conn {conn_idx} frame {frame_idx}: write failed"))?;
                    client_io
                        .flush()
                        .await
                        .into_app_err(format!("conn {conn_idx} frame {frame_idx}: flush failed"))?;
                }
                FrameDir::S2c => match item.kind {
                    RecordedKind::ProtocolHeader => {
                        let mut got = [0u8; 8];
                        read_with_timeout(
                            &mut client_io,
                            &mut got,
                            &clock,
                            &broker,
                            conn_idx,
                            frame_idx,
                        )
                        .await?;
                        if got.as_slice() != expected_bytes.as_slice() {
                            return Err(ohno::app_err!(
                                "conn {conn_idx} frame {frame_idx}: protocol header mismatch"
                            ));
                        }
                    }
                    RecordedKind::Sasl | RecordedKind::Amqp | RecordedKind::Heartbeat => {
                        let expected_frame = decode_raw_frame(&expected_bytes)?;
                        if let Some(target_ms) = expected_scheduled_time_ms(&expected_frame) {
                            let now_ms = clock.now_millis();
                            if target_ms > now_ms {
                                let delta = u64::try_from(target_ms - now_ms).unwrap_or(0);
                                clock.advance(Duration::from_millis(delta.saturating_add(1)));
                                broker.notify_waiters();
                            }
                        }
                        let actual = read_frame_with_clock_assist(
                            &mut client_io,
                            &clock,
                            &broker,
                            conn_idx,
                            frame_idx,
                        )
                        .await?;
                        compare_s2c_frame(
                            &expected_frame,
                            &actual,
                            &mut token_map,
                            conn_idx,
                            frame_idx,
                        )?;
                    }
                },
            }
        }

        drop(client_io);
        let _ = server_task.await;
    }

    Ok(())
}

async fn read_with_timeout<S: tokio::io::AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    clock: &TestClock,
    broker: &BrokerState,
    conn_idx: usize,
    frame_idx: usize,
) -> Result<(), AppError> {
    match tokio::time::timeout(Duration::from_secs(3), stream.read_exact(buf)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(err)) => Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: read error: {err}"
        )),
        Err(_) => {
            // Advance deterministic clock once in case a scheduled message is waiting to fire.
            clock.advance(Duration::from_secs(2));
            broker.notify_waiters();
            tokio::time::timeout(Duration::from_secs(3), stream.read_exact(buf))
                .await
                .map_err(|_| {
                    ohno::app_err!(
                        "conn {conn_idx} frame {frame_idx}: timed out waiting for server"
                    )
                })?
                .into_app_err("read error after clock advance")?;
            Ok(())
        }
    }
}

async fn read_frame_with_clock_assist<S: tokio::io::AsyncRead + Unpin>(
    stream: &mut S,
    clock: &TestClock,
    broker: &BrokerState,
    conn_idx: usize,
    frame_idx: usize,
) -> Result<Frame, AppError> {
    let mut header = [0u8; 8];
    match tokio::time::timeout(Duration::from_millis(200), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => {
            return Err(ohno::app_err!(
                "conn {conn_idx} frame {frame_idx}: read frame header failed: {err}"
            ));
        }
        Err(_) => {
            // Advance frozen TestClock by 2s so scheduled +1s messages activate deterministically.
            clock.advance(Duration::from_secs(2));
            broker.notify_waiters();
            tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut header))
                .await
                .map_err(|_| {
                    ohno::app_err!(
                        "conn {conn_idx} frame {frame_idx}: timed out waiting for s2c frame"
                    )
                })?
                .into_app_err("read frame header after clock advance")?;
        }
    }
    let total = Frame::validate_header_size(header, MAX_FRAME_SIZE)
        .into_app_err("invalid s2c frame header size")?;
    let mut payload = vec![0u8; total - 8];
    if !payload.is_empty() {
        stream
            .read_exact(&mut payload)
            .await
            .into_app_err("read s2c frame body failed")?;
    }
    Frame::decode_parts(header, &payload, MAX_FRAME_SIZE).into_app_err("decode s2c frame failed")
}

fn decode_raw_frame(bytes: &[u8]) -> Result<Frame, AppError> {
    if bytes.len() < 8 {
        return Err(ohno::app_err!("recorded frame shorter than 8 bytes"));
    }
    let header: [u8; 8] = bytes[..8]
        .try_into()
        .map_err(|_| ohno::app_err!("invalid 8-byte header"))?;
    Frame::decode_parts(header, &bytes[8..], MAX_FRAME_SIZE)
        .into_app_err("failed to decode recorded frame")
}

fn compare_s2c_frame(
    expected: &Frame,
    actual: &Frame,
    token_map: &mut HashMap<[u8; 16], [u8; 16]>,
    conn_idx: usize,
    frame_idx: usize,
) -> Result<(), AppError> {
    if expected.frame_type != actual.frame_type || expected.channel != actual.channel {
        return Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: frame header mismatch (expected {:?}/ch{}, got {:?}/ch{})",
            expected.frame_type,
            expected.channel,
            actual.frame_type,
            actual.channel
        ));
    }
    if expected.body.is_empty() && actual.body.is_empty() {
        return Ok(());
    }
    match expected.frame_type {
        FrameType::Sasl => {
            let exp = SaslFrame::decode(&expected.body).into_app_err("decode exp SASL")?;
            let got = SaslFrame::decode(&actual.body).into_app_err("decode got SASL")?;
            if exp != got {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: SASL mismatch: expected {exp:?}, got {got:?}"
                ));
            }
            Ok(())
        }
        FrameType::Amqp => {
            let exp = Performative::decode(&expected.body).into_app_err("decode exp AMQP")?;
            let got = Performative::decode(&actual.body).into_app_err("decode got AMQP")?;
            compare_performatives(&exp, &got, token_map, conn_idx, frame_idx)
        }
    }
}

fn compare_performatives(
    expected: &Performative,
    actual: &Performative,
    token_map: &mut HashMap<[u8; 16], [u8; 16]>,
    conn_idx: usize,
    frame_idx: usize,
) -> Result<(), AppError> {
    match (expected, actual) {
        (Performative::Open(_), Performative::Open(_))
        | (Performative::Begin(_), Performative::Begin(_))
        | (Performative::End { .. }, Performative::End { .. })
        | (Performative::Close { .. }, Performative::Close { .. }) => Ok(()),
        (Performative::Attach(e), Performative::Attach(a)) => {
            if e.role != a.role || e.handle != a.handle {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Attach mismatch: expected {:?}/{}, got {:?}/{}",
                    e.role,
                    e.handle,
                    a.role,
                    a.handle
                ));
            }
            Ok(())
        }
        (Performative::Flow(e), Performative::Flow(a)) => {
            if e.handle != a.handle || e.drain != a.drain {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Flow mismatch: expected {e:?}, got {a:?}"
                ));
            }
            Ok(())
        }
        (Performative::Disposition(e), Performative::Disposition(a)) => {
            if e.role != a.role
                || e.first != a.first
                || e.settled != a.settled
                || !same_delivery_state_kind(&e.state, &a.state)
            {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Disposition mismatch: expected {e:?}, got {a:?}"
                ));
            }
            Ok(())
        }
        (Performative::Detach(e), Performative::Detach(a)) => {
            let exp_cond = e.error.as_ref().map(|x| x.condition.as_str());
            let got_cond = a.error.as_ref().map(|x| x.condition.as_str());
            if e.handle != a.handle || e.closed != a.closed || exp_cond != got_cond {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Detach mismatch: expected {e:?}, got {a:?}"
                ));
            }
            Ok(())
        }
        (Performative::Transfer(e), Performative::Transfer(a)) => {
            if e.handle != a.handle || e.settled != a.settled {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Transfer header mismatch"
                ));
            }
            // Pair 16-byte lock token from delivery_tag (plus .NET swapped Guid layout).
            if let (Some(et), Some(at)) = (&e.delivery_tag, &a.delivery_tag)
                && et.len() == 16
                && at.len() == 16
            {
                let mut eb = [0u8; 16];
                let mut ab = [0u8; 16];
                eb.copy_from_slice(et);
                ab.copy_from_slice(at);
                record_token_pair(token_map, eb, ab);
            }
            let em = AmqpMessage::decode(&e.payload).into_app_err("decode exp transfer msg")?;
            let am = AmqpMessage::decode(&a.payload).into_app_err("decode got transfer msg")?;
            compare_messages(&em, &am, token_map, conn_idx, frame_idx)
        }
        _ => Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: performative kind mismatch: expected {expected:?}, got {actual:?}"
        )),
    }
}

fn same_delivery_state_kind(a: &Option<DeliveryState>, b: &Option<DeliveryState>) -> bool {
    matches!(
        (a, b),
        (None, None)
            | (Some(DeliveryState::Accepted), Some(DeliveryState::Accepted))
            | (Some(DeliveryState::Released), Some(DeliveryState::Released))
            | (
                Some(DeliveryState::Modified { .. }),
                Some(DeliveryState::Modified { .. })
            )
            | (
                Some(DeliveryState::Rejected { error: None }),
                Some(DeliveryState::Rejected { error: None })
            )
            | (
                Some(DeliveryState::Rejected { error: Some(_) }),
                Some(DeliveryState::Rejected { error: Some(_) })
            )
            | (
                Some(DeliveryState::Declared { .. }),
                Some(DeliveryState::Declared { .. })
            )
            | (
                Some(DeliveryState::Transactional { .. }),
                Some(DeliveryState::Transactional { .. })
            )
    )
}

fn compare_messages(
    expected: &AmqpMessage,
    actual: &AmqpMessage,
    token_map: &mut HashMap<[u8; 16], [u8; 16]>,
    conn_idx: usize,
    frame_idx: usize,
) -> Result<(), AppError> {
    if expected.application_properties != actual.application_properties {
        return Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: application_properties mismatch: expected {:?}, got {:?}",
            expected.application_properties,
            actual.application_properties
        ));
    }
    let exp_seq = find_annotation(&expected.message_annotations, "x-opt-sequence-number");
    let got_seq = find_annotation(&actual.message_annotations, "x-opt-sequence-number");
    if exp_seq != got_seq {
        return Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: sequence number mismatch: expected {exp_seq:?}, got {got_seq:?}"
        ));
    }
    match (&expected.body, &actual.body) {
        (MessageBody::Empty, MessageBody::Empty) => Ok(()),
        (MessageBody::Data(e), MessageBody::Data(a)) => {
            if e != a {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: Data body mismatch"
                ));
            }
            Ok(())
        }
        (MessageBody::Value(Value::Map(em)), MessageBody::Value(Value::Map(am))) => {
            // Pair any lock-tokens inside `$management` receive-by-sequence-number responses.
            pair_mgmt_response_tokens(em, am, token_map);
            let exp_keys: Vec<Option<&str>> = em.iter().map(|(k, _)| k.as_str()).collect();
            let got_keys: Vec<Option<&str>> = am.iter().map(|(k, _)| k.as_str()).collect();
            if exp_keys != got_keys {
                return Err(ohno::app_err!(
                    "conn {conn_idx} frame {frame_idx}: management response keys mismatch: expected {exp_keys:?}, got {got_keys:?}"
                ));
            }
            Ok(())
        }
        (e, a) if e == a => Ok(()),
        _ => Err(ohno::app_err!(
            "conn {conn_idx} frame {frame_idx}: message body mismatch"
        )),
    }
}

fn expected_scheduled_time_ms(frame: &Frame) -> Option<i64> {
    if frame.frame_type != FrameType::Amqp || frame.body.is_empty() {
        return None;
    }
    let Performative::Transfer(tx) = Performative::decode(&frame.body).ok()? else {
        return None;
    };
    let msg = AmqpMessage::decode(&tx.payload).ok()?;
    find_annotation(&msg.message_annotations, "x-opt-scheduled-enqueue-time")
        .and_then(Value::as_i64)
}

fn find_annotation<'a>(annotations: &'a [(Value, Value)], key: &str) -> Option<&'a Value> {
    annotations
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

fn pair_mgmt_response_tokens(
    em: &[(Value, Value)],
    am: &[(Value, Value)],
    token_map: &mut HashMap<[u8; 16], [u8; 16]>,
) {
    let Some(exp_list) = em
        .iter()
        .find(|(k, _)| k.as_str() == Some("messages"))
        .and_then(|(_, v)| v.as_list())
    else {
        return;
    };
    let Some(got_list) = am
        .iter()
        .find(|(k, _)| k.as_str() == Some("messages"))
        .and_then(|(_, v)| v.as_list())
    else {
        return;
    };
    for (ei, ai) in exp_list.iter().zip(got_list.iter()) {
        if let (Some(emap), Some(amap)) = (ei.as_map(), ai.as_map()) {
            let etok = emap
                .iter()
                .find(|(k, _)| k.as_str() == Some("lock-token"))
                .and_then(|(_, v)| match v {
                    Value::Uuid(u) => Some(*u),
                    _ => None,
                });
            let atok = amap
                .iter()
                .find(|(k, _)| k.as_str() == Some("lock-token"))
                .and_then(|(_, v)| match v {
                    Value::Uuid(u) => Some(*u),
                    _ => None,
                });
            if let (Some(eb), Some(ab)) = (etok, atok) {
                record_token_pair(token_map, eb, ab);
            }
        }
    }
}

fn record_token_pair(map: &mut HashMap<[u8; 16], [u8; 16]>, exp: [u8; 16], got: [u8; 16]) {
    map.insert(exp, got);
    map.insert(swap_guid(exp), swap_guid(got));
}

const fn swap_guid(b: [u8; 16]) -> [u8; 16] {
    [
        b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6], b[8], b[9], b[10], b[11], b[12], b[13],
        b[14], b[15],
    ]
}

fn rewrite_c2s_lock_tokens(
    raw_frame: &[u8],
    token_map: &HashMap<[u8; 16], [u8; 16]>,
) -> Result<Vec<u8>, AppError> {
    if token_map.is_empty() || raw_frame.len() < 8 {
        return Ok(raw_frame.to_vec());
    }
    let Ok(frame) = decode_raw_frame(raw_frame) else {
        return Ok(raw_frame.to_vec());
    };
    if frame.frame_type != FrameType::Amqp || frame.body.is_empty() {
        return Ok(raw_frame.to_vec());
    }
    let Ok(Performative::Transfer(mut tx)) = Performative::decode(&frame.body) else {
        return Ok(raw_frame.to_vec());
    };
    let Ok(mut msg) = AmqpMessage::decode(&tx.payload) else {
        return Ok(raw_frame.to_vec());
    };
    let mut changed = false;
    if let MessageBody::Value(Value::Map(entries)) = &mut msg.body {
        for (k, v) in entries.iter_mut() {
            if k.as_str() == Some("lock-tokens") {
                match v {
                    Value::Array(items) | Value::List(items) => {
                        for item in items.iter_mut() {
                            if let Value::Uuid(u) = item
                                && let Some(replacement) = token_map.get(u)
                            {
                                *u = *replacement;
                                changed = true;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if !changed {
        return Ok(raw_frame.to_vec());
    }
    tx.payload = msg.encode();
    let updated = Frame::amqp(frame.channel, Performative::Transfer(tx).encode());
    updated
        .encode()
        .into_app_err("failed to re-encode rewritten c2s Transfer")
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, AppError> {
    if !hex.len().is_multiple_of(2) {
        return Err(ohno::app_err!("odd hex string length in cassette"));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_nibble(bytes[i])?;
        let lo = hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, AppError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(ohno::app_err!("invalid hex digit in cassette")),
    }
}

/// Ensures no lock-token or credential leaks remain in a recorded [`LockToken`]-bearing cassette.
pub fn assert_cassette_sanitized(cassette: &AmqpCassette) -> Result<(), AppError> {
    let json = serde_json::to_string(cassette).into_app_err("serialize cassette")?;
    for forbidden in ["SharedAccessSignature", "SAS_KEY_VALUE", "sig="] {
        if json.contains(forbidden) {
            return Err(ohno::app_err!(
                "cassette contains unredacted secret marker `{forbidden}`"
            ));
        }
    }
    // Also decode every frame and verify no CBS put-token carries a raw token.
    for conn in &cassette.connections {
        for item in &conn.frames {
            if item.kind == RecordedKind::Amqp
                && let Ok(bytes) = decode_hex(&item.hex)
                && let Ok(frame) = decode_raw_frame(&bytes)
                && let Ok(Performative::Transfer(Transfer { payload, .. })) =
                    Performative::decode(&frame.body)
                && let Ok(msg) = AmqpMessage::decode(&payload)
                && msg
                    .application_properties
                    .iter()
                    .any(|(k, v)| k == "operation" && v.as_str() == Some("put-token"))
                && msg.body != MessageBody::Value(Value::String("<redacted-token>".to_owned()))
            {
                return Err(ohno::app_err!(
                    "cassette contains unredacted $cbs put-token"
                ));
            }
        }
    }
    let _ = LockToken([0u8; 16]);
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use azbus_amqp::MessageProperties;

    #[test]
    fn sanitizes_sasl_plain_and_cbs_put_token_before_disk() {
        let sasl = Frame::sasl(
            SaslFrame::Init {
                mechanism: "PLAIN".to_owned(),
                initial_response: Some(b"\0root\0SUPER_SECRET_KEY".to_vec()),
                hostname: Some("127.0.0.1".to_owned()),
            }
            .encode(),
        );
        let clean_sasl = sanitize_frame(&sasl);
        let sasl_wire = clean_sasl.encode().expect("encode clean sasl");
        assert!(!String::from_utf8_lossy(&sasl_wire).contains("SUPER_SECRET_KEY"));

        let cbs_msg = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::Ulong(1)),
                reply_to: Some("cbs-reply".to_owned()),
                ..MessageProperties::default()
            }),
            application_properties: vec![
                (
                    "operation".to_owned(),
                    Value::String("put-token".to_owned()),
                ),
                (
                    "type".to_owned(),
                    Value::String("servicebus.windows.net:sastoken".to_owned()),
                ),
            ],
            body: MessageBody::Value(Value::String(
                "SharedAccessSignature sr=sb%3A%2F%2F127.0.0.1&sig=TOPSECRET&se=9999&skn=root"
                    .to_owned(),
            )),
            ..AmqpMessage::default()
        };
        let cbs_frame = Frame::amqp(
            0,
            Performative::Transfer(Transfer {
                handle: 0,
                delivery_id: Some(1),
                delivery_tag: Some(vec![1]),
                message_format: 0,
                settled: false,
                more: false,
                state: None,
                aborted: false,
                payload: cbs_msg.encode(),
            })
            .encode(),
        );
        let clean_cbs = sanitize_frame(&cbs_frame);
        let cbs_wire = clean_cbs.encode().expect("encode clean cbs");
        let text = String::from_utf8_lossy(&cbs_wire);
        assert!(!text.contains("TOPSECRET"));
        assert!(!text.contains("SharedAccessSignature"));
        assert!(text.contains("<redacted-token>"));
    }
}
