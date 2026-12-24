//! Async AMQP 1.0 connection driver running on `arty` workers via `azuniverse-runtime`.

use crate::amqp_delivery::{Storing, handle_disposition, handle_transfer, pump_deliveries};
use crate::auth::{AuthContext, GrantedAccess, Operation};
use crate::cassette::{CassetteRecorder, ConnectionRecorder, FrameDir};
use crate::events::EventEmitter;
use crate::held_sessions::{HeldSession, HeldSessions};
use crate::store::BrokerStore;
use crate::store_tx::StagedTxOp;
use crate::wire::{
    EntityName, EntityTarget, LockToken, ReceiveMode, ServiceBusError, SubQueue,
    subscription_storage_path,
};
use azbus_amqp::{
    AmqpError, Attach, Begin, DeliveryState, Detach, ErrorCondition, Flow, Frame, FrameType,
    MAX_FRAME_SIZE, Open, Performative, ProtocolHeader, Role, SaslCode, SaslFrame, Transfer, Value,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::warn;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

const DEFAULT_MAX_FRAME_SIZE: u32 = 262_144;
/// The Azure Service Bus Standard limit for one message or batch, including properties.
pub const DEFAULT_MAX_MESSAGE_SIZE: usize = 256 * 1024;
pub(crate) const INITIAL_RECEIVER_CREDIT: u32 = 1000;
/// Transfer frames a client may send on one session before it must wait for a flow.
pub(crate) const SESSION_WINDOW: u32 = 2048;

const FIRST_OUTGOING_ID: u32 = 1;
/// Keeps a client with a tiny idle timeout from getting a flood of empty frames.
const MIN_SILENCE: Duration = Duration::from_millis(100);
const RECHECK: Duration = Duration::from_millis(250);

/// Shared broker state accessible by every AMQP connection task.
#[derive(Clone)]
pub struct BrokerState {
    pub store: BrokerStore,
    pub container_id: String,
    pub notify: Arc<Notify>,
    pub recorder: Option<Arc<CassetteRecorder>>,
    pub auth: Option<AuthContext>,
    pub events: Option<EventEmitter>,
    pub faults: Option<Arc<azuniverse_faults::Faults>>,
    /// The largest message or batch that a client may send over AMQP, in bytes.
    pub max_message_size: usize,
}

impl BrokerState {
    pub fn new(store: BrokerStore, container_id: impl Into<String>) -> Self {
        Self {
            store,
            container_id: container_id.into(),
            notify: Arc::new(Notify::new()),
            recorder: None,
            auth: None,
            events: None,
            faults: None,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        }
    }

    pub fn with_recorder(mut self, recorder: Arc<CassetteRecorder>) -> Self {
        self.recorder = Some(recorder);
        self
    }

    pub fn with_auth(mut self, auth: AuthContext) -> Self {
        self.auth = Some(auth);
        self
    }

    pub fn with_events(mut self, events: EventEmitter) -> Self {
        self.events = Some(events);
        self
    }

    pub fn with_faults(mut self, faults: Arc<azuniverse_faults::Faults>) -> Self {
        self.faults = Some(faults);
        self
    }

    pub fn with_max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    pub fn notify_waiters(&self) {
        self.notify.notify_waiters();
    }

    pub fn notify_enqueued(&self, entity: &EntityName) {
        self.notify.notify_waiters();
        if let Some(emitter) = &self.events {
            emitter.emit_active_available(entity);
        }
    }

    pub fn notify_dead_lettered(&self, entity: &EntityName) {
        self.notify.notify_waiters();
        if let Some(emitter) = &self.events {
            emitter.emit_dead_letter_available(entity);
        }
    }
}

pub(crate) struct ConnIo<S> {
    pub(crate) stream: S,
    pub(crate) rec: Option<ConnectionRecorder>,
    /// The start of a frame that has not fully arrived.
    partial: Vec<u8>,
    /// The largest frame the client accepts.
    pub(crate) peer_max_frame_size: u32,
    last_write: Instant,
    /// How long Azbus may stay silent. A client drops a connection that is idle for too long.
    max_silence: Option<Duration>,
}

impl<S: AsyncRead + Unpin> ConnIo<S> {
    async fn read_protocol_header(&mut self) -> Result<ProtocolHeader, AmqpError> {
        let mut buf = [0u8; 8];
        self.stream
            .read_exact(&mut buf)
            .await
            .map_err(|_| AmqpError::Truncated)?;
        let header = ProtocolHeader::parse(buf)?;
        if let Some(rec) = &self.rec {
            rec.record_header(FrameDir::C2s, header);
        }
        Ok(header)
    }

    async fn read_frame(&mut self, max_frame_size: u32) -> Result<Frame, AmqpError> {
        self.read_frame_or_eof(max_frame_size)
            .await?
            .ok_or(AmqpError::Truncated)
    }

    /// Reads one frame, or `None` when the peer closed the connection between frames.
    ///
    /// Safe to cancel in `select!`: bytes already read stay in `partial` for the next call.
    async fn read_frame_or_eof(&mut self, max_frame_size: u32) -> Result<Option<Frame>, AmqpError> {
        if !self.fill_partial(8).await? {
            return if self.partial.is_empty() {
                Ok(None)
            } else {
                Err(AmqpError::Truncated)
            };
        }
        let mut header = [0u8; 8];
        header.copy_from_slice(&self.partial[..8]);
        let total_size = Frame::validate_header_size(header, max_frame_size)?;
        if !self.fill_partial(total_size).await? {
            return Err(AmqpError::Truncated);
        }
        let wire = std::mem::take(&mut self.partial);
        let frame = Frame::decode_parts(header, &wire[8..], max_frame_size)?;
        if let Some(rec) = &self.rec {
            rec.record_frame(FrameDir::C2s, &frame);
        }
        Ok(Some(frame))
    }

    /// Reads until `partial` holds `len` bytes and never more. Returns `false` at the end of
    /// the stream.
    async fn fill_partial(&mut self, len: usize) -> Result<bool, AmqpError> {
        while self.partial.len() < len {
            let missing = len - self.partial.len();
            self.partial.reserve_exact(missing);
            // One `read_buf` either adds what it read or, when cancelled, has read nothing.
            let read = (&mut self.stream)
                .take(missing as u64)
                .read_buf(&mut self.partial)
                .await
                .map_err(|_| AmqpError::Truncated)?;
            if read == 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl<S: AsyncWrite + Unpin> ConnIo<S> {
    async fn write_protocol_header(&mut self, header: ProtocolHeader) -> Result<(), AmqpError> {
        if let Some(rec) = &self.rec {
            rec.record_header(FrameDir::S2c, header);
        }
        self.write_raw(&header.as_bytes()).await
    }

    async fn write_frame(&mut self, frame: &Frame) -> Result<(), AmqpError> {
        if let Some(rec) = &self.rec {
            rec.record_frame(FrameDir::S2c, frame);
        }
        let wire = frame.encode()?;
        self.write_raw(&wire).await
    }

    async fn write_raw(&mut self, bytes: &[u8]) -> Result<(), AmqpError> {
        self.stream
            .write_all(bytes)
            .await
            .map_err(|_| AmqpError::Truncated)?;
        self.last_write = Instant::now();
        self.stream.flush().await.map_err(|_| AmqpError::Truncated)
    }
}

#[derive(Debug, Clone)]
pub(crate) enum LinkKind {
    CbsInbound,
    CbsOutbound {
        reply_to: Option<String>,
        queued: VecDeque<Vec<u8>>,
    },
    CoordinatorInbound,
    ManagementInbound {
        queue: EntityName,
        sub_queue: SubQueue,
    },
    ManagementOutbound {
        reply_to: Option<String>,
        queued: VecDeque<Vec<u8>>,
    },
    QueueInbound {
        queue: EntityName,
    },
    TopicInbound {
        topic: EntityName,
    },
    QueueOutbound {
        queue: EntityName,
        sub_queue: SubQueue,
        mode: ReceiveMode,
        session_id: Option<String>,
        session_owner: Option<String>,
    },
}

#[derive(Debug)]
pub(crate) struct LinkState {
    pub(crate) local_handle: u32,
    pub(crate) remote_handle: u32,
    pub(crate) role: Role,
    pub(crate) delivery_count: u32,
    pub(crate) credit: u32,
    pub(crate) kind: LinkKind,
    /// A message whose frames have not all arrived. It ends with its link.
    pub(crate) pending: Option<PendingTransfer>,
    /// What waits to be sent on this link, in order. Azbus takes no more messages from the
    /// store for it until this is empty.
    pub(crate) outgoing: VecDeque<Outgoing>,
}

impl LinkState {
    /// In receive-and-delete mode, what waits to be sent is no longer in the store.
    fn owes_deleted_messages(&self) -> bool {
        let deletes = matches!(
            self.kind,
            LinkKind::QueueOutbound {
                mode: ReceiveMode::ReceiveAndDelete,
                ..
            }
        );
        deletes && !self.outgoing.is_empty()
    }

    fn held_session(&self) -> Option<HeldSession> {
        match &self.kind {
            LinkKind::QueueOutbound {
                queue,
                session_id: Some(session),
                session_owner: Some(owner),
                ..
            } => Some(HeldSession {
                entity: queue.clone(),
                owner: owner.clone(),
                session: Some(session.clone()),
            }),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PendingTransfer {
    pub(crate) delivery_id: u32,
    pub(crate) message_format: u32,
    pub(crate) settled: bool,
    pub(crate) state: Option<DeliveryState>,
    /// Bytes received so far. `payload` is dropped once this passes the limit.
    pub(crate) size: usize,
    pub(crate) payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub(crate) struct UnsettledDelivery {
    pub(crate) queue: EntityName,
    pub(crate) sub_queue: SubQueue,
    pub(crate) lock_token: LockToken,
}

#[derive(Debug)]
pub(crate) enum Outgoing {
    Delivery {
        transfer: Transfer,
        /// How many bytes of the payload were sent.
        sent: usize,
        /// What to settle once the client answers.
        lock: Option<UnsettledDelivery>,
    },
    /// A flow that counts the deliveries before it.
    Flow(Flow),
}

pub(crate) struct SessionState {
    pub(crate) local_channel: u16,
    pub(crate) next_incoming_id: u32,
    /// Transfer frames received since the last flow that renewed the client's window.
    pub(crate) unannounced_frames: u32,
    /// Counts transfer frames; a large delivery uses several.
    pub(crate) next_outgoing_id: u32,
    /// Transfer frames the client still takes before Azbus must wait for its next flow.
    pub(crate) client_window: u32,
    /// The link that was served last, so that links take turns.
    pub(crate) last_served: u32,
    pub(crate) next_delivery_id: u32,
    pub(crate) next_local_handle: u32,
    pub(crate) links_by_remote: BTreeMap<u32, LinkState>,
    pub(crate) unsettled: BTreeMap<u32, UnsettledDelivery>,
}

impl SessionState {
    /// A flow for the session, or for one link when `link` holds its handle, delivery count
    /// and credit. Every flow renews the client's window.
    pub(crate) fn flow(&mut self, link: Option<(u32, u32, u32)>) -> Flow {
        self.unannounced_frames = 0;
        Flow {
            next_incoming_id: Some(self.next_incoming_id),
            incoming_window: SESSION_WINDOW,
            next_outgoing_id: self.next_outgoing_id,
            outgoing_window: SESSION_WINDOW,
            handle: link.map(|(handle, _, _)| handle),
            delivery_count: link.map(|(_, delivery_count, _)| delivery_count),
            link_credit: link.map(|(_, _, credit)| credit),
            available: None,
            drain: false,
            echo: false,
        }
    }

    fn new(local_channel: u16, client: &Begin) -> Self {
        Self {
            local_channel,
            next_incoming_id: client.next_outgoing_id,
            client_window: client.incoming_window,
            last_served: 0,
            unannounced_frames: 0,
            next_outgoing_id: FIRST_OUTGOING_ID,
            next_delivery_id: 1,
            next_local_handle: 0,
            links_by_remote: BTreeMap::new(),
            unsettled: BTreeMap::new(),
        }
    }

    /// The client's window counts from the last frame it had seen when it sent `flow`.
    fn renew_client_window(&mut self, flow: &Flow) {
        let seen = flow.next_incoming_id.unwrap_or(FIRST_OUTGOING_ID);
        let on_the_way = self.next_outgoing_id.wrapping_sub(seen);
        self.client_window = flow.incoming_window.saturating_sub(on_the_way);
    }
}

/// Serves one AMQP 1.0 connection until closed by the peer or an error occurs.
pub async fn serve_connection<S>(stream: S, broker: BrokerState) -> Result<(), AmqpError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let conn_owner = format!("conn-{}", NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed));
    let rec = broker
        .recorder
        .as_ref()
        .map(|recorder| recorder.open_connection());
    let mut io = ConnIo {
        stream,
        rec,
        partial: Vec::new(),
        peer_max_frame_size: DEFAULT_MAX_FRAME_SIZE,
        last_write: Instant::now(),
        max_silence: None,
    };
    let mut held_sessions = HeldSessions::new(broker.store.clone(), conn_owner);
    let result = serve_connection_inner(&mut io, &broker, &mut held_sessions).await;
    held_sessions.release_all().await;
    if let Some(recorder) = &broker.recorder {
        recorder.flush_or_warn().await;
    }
    result
}

async fn serve_connection_inner<S>(
    io: &mut ConnIo<S>,
    broker: &BrokerState,
    held_sessions: &mut HeldSessions,
) -> Result<(), AmqpError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut negotiated_max_frame = DEFAULT_MAX_FRAME_SIZE;

    // 1. Optional SASL security layer negotiation, followed by AMQP 1.0 header.
    let first_header = io.read_protocol_header().await?;
    match first_header {
        ProtocolHeader::Sasl => {
            io.write_protocol_header(ProtocolHeader::Sasl).await?;
            let mechs = Frame::sasl(SaslFrame::default_mechanisms().encode());
            io.write_frame(&mechs).await?;

            let init_frame = io.read_frame(negotiated_max_frame).await?;
            if init_frame.frame_type != FrameType::Sasl {
                return Err(AmqpError::InvalidFrameHeader("expected SASL Init frame"));
            }
            let sasl_in = SaslFrame::decode(&init_frame.body)?;
            let code = match sasl_in {
                SaslFrame::Init { mechanism, .. }
                    if matches!(mechanism.as_str(), "MSSBCBS" | "PLAIN" | "ANONYMOUS") =>
                {
                    SaslCode::Ok
                }
                _ => SaslCode::Auth,
            };
            let outcome = Frame::sasl(SaslFrame::Outcome { code }.encode());
            io.write_frame(&outcome).await?;
            if code != SaslCode::Ok {
                return Ok(());
            }

            let amqp_header = io.read_protocol_header().await?;
            if amqp_header != ProtocolHeader::Amqp {
                return Err(AmqpError::InvalidProtocolHeader(amqp_header.as_bytes()));
            }
            io.write_protocol_header(ProtocolHeader::Amqp).await?;
        }
        ProtocolHeader::Amqp => {
            io.write_protocol_header(ProtocolHeader::Amqp).await?;
        }
    }

    // 2. Main AMQP frame + delivery pump loop.
    let mut sessions: BTreeMap<u16, SessionState> = BTreeMap::new();
    let mut transactions: BTreeMap<Vec<u8>, Vec<StagedTxOp>> = BTreeMap::new();
    let mut next_txn_seq: u64 = 1;
    let mut next_delivery_tag_seq: u64 = 1;
    let mut storing: Option<Storing> = None;
    let mut sessions_checked = Instant::now();
    let mut conn_granted = if broker.auth.as_ref().is_some_and(AuthContext::is_enforced) {
        GrantedAccess::default()
    } else {
        GrantedAccess::full()
    };

    loop {
        let notified = broker.notify.notified();
        tokio::pin!(notified);

        if sessions_checked.elapsed() >= RECHECK {
            close_lost_sessions(io, broker, &mut sessions, held_sessions).await?;
            sessions_checked = Instant::now();
        }

        // Send some ready deliveries before looking at the socket again.
        let more = pump_deliveries(io, broker, &mut sessions, &mut next_delivery_tag_seq).await?;

        // Scheduled messages become due and locks run out without any event.
        let must_recheck = sessions.values().any(|s| {
            s.links_by_remote.values().any(|l| match &l.kind {
                LinkKind::QueueOutbound { session_id, .. } => l.credit > 0 || session_id.is_some(),
                _ => false,
            })
        });

        let sign_of_life = io.max_silence.map(|silence| io.last_write + silence);
        let frame_opt = tokio::select! {
            biased;
            result = Storing::result(&mut storing) => {
                if let Some(stored) = storing.take() {
                    stored.finish(io, broker, &mut sessions, result).await?;
                }
                continue;
            }
            () = sleep_until(sign_of_life) => {
                io.write_frame(&Frame::amqp(0, Vec::new())).await?;
                continue;
            }
            res = io.read_frame_or_eof(negotiated_max_frame) => res?,
            () = std::future::ready(()), if more => continue,
            () = &mut notified => continue,
            () = tokio::time::sleep(RECHECK), if must_recheck => continue,
        };

        let Some(frame) = frame_opt else {
            return Ok(());
        };
        if frame.body.is_empty() {
            // Empty heartbeat frame: ignore.
            continue;
        }
        let perf = Performative::decode(&frame.body)?;
        if storing.as_ref().is_some_and(|current| {
            current.must_finish_before(frame.channel, &perf, sessions.get(&frame.channel))
        }) {
            let result = Storing::result(&mut storing).await;
            if let Some(stored) = storing.take() {
                stored.finish(io, broker, &mut sessions, result).await?;
            }
        }
        match perf {
            Performative::Open(client_open) => {
                negotiated_max_frame = client_open
                    .max_frame_size
                    .clamp(512, MAX_FRAME_SIZE)
                    .min(DEFAULT_MAX_FRAME_SIZE);
                io.peer_max_frame_size = negotiated_max_frame;
                io.max_silence = client_open
                    .idle_timeout_ms
                    .filter(|timeout| *timeout > 0)
                    .map(|timeout| Duration::from_millis(u64::from(timeout) / 2).max(MIN_SILENCE));
                let reply = Performative::Open(Open {
                    container_id: broker.container_id.clone(),
                    hostname: None,
                    max_frame_size: negotiated_max_frame,
                    channel_max: 255,
                    idle_timeout_ms: Some(120_000),
                });
                io.write_frame(&Frame::amqp(0, reply.encode())).await?;
            }
            Performative::Begin(client_begin) => {
                let channel = frame.channel;
                sessions.insert(channel, SessionState::new(channel, &client_begin));
                let reply = Performative::Begin(Begin {
                    remote_channel: Some(channel),
                    next_outgoing_id: FIRST_OUTGOING_ID,
                    incoming_window: SESSION_WINDOW,
                    outgoing_window: SESSION_WINDOW,
                    handle_max: 255,
                });
                io.write_frame(&Frame::amqp(channel, reply.encode()))
                    .await?;
            }
            Performative::Attach(attach) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_attach(io, broker, session, attach, held_sessions, &conn_granted)
                        .await?;
                }
            }
            Performative::Flow(flow) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_flow(io, session, flow).await?;
                }
            }
            Performative::Transfer(tx) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_transfer(
                        io,
                        broker,
                        session,
                        tx,
                        &mut transactions,
                        &mut next_txn_seq,
                        &mut conn_granted,
                        &mut storing,
                    )
                    .await?;
                }
            }
            Performative::Disposition(disp) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_disposition(io, broker, session, disp, &mut transactions).await?;
                }
            }
            Performative::Detach(detach) => {
                if let Some(session) = sessions.get_mut(&frame.channel)
                    && let Some(link) = session.links_by_remote.remove(&detach.handle)
                {
                    if let Some(held) = link.held_session() {
                        held_sessions.release(&held).await;
                    }
                    let reply = Performative::Detach(Detach {
                        handle: link.local_handle,
                        closed: detach.closed,
                        error: None,
                    });
                    io.write_frame(&Frame::amqp(session.local_channel, reply.encode()))
                        .await?;
                }
            }
            Performative::End { .. } => {
                // The links of the session end with it.
                let ended = sessions.remove(&frame.channel);
                let links = ended
                    .iter()
                    .flat_map(|session| session.links_by_remote.values());
                for held in links.filter_map(LinkState::held_session) {
                    held_sessions.release(&held).await;
                }
                let reply = Performative::End { error: None };
                io.write_frame(&Frame::amqp(frame.channel, reply.encode()))
                    .await?;
            }
            Performative::Close { .. } => {
                let reply = Performative::Close { error: None };
                let _ = io.write_frame(&Frame::amqp(0, reply.encode())).await;
                return Ok(());
            }
        }
    }
}

/// Closes each receiver whose session lock ran out or went to another receiver, as Azure does.
/// It would otherwise wait for messages that it can't get any more.
async fn close_lost_sessions<S: AsyncWrite + Unpin>(
    io: &mut ConnIo<S>,
    broker: &BrokerState,
    sessions: &mut BTreeMap<u16, SessionState>,
    held_sessions: &mut HeldSessions,
) -> Result<(), AmqpError> {
    for session in sessions.values_mut() {
        let mut lost = Vec::new();
        for link in session.links_by_remote.values() {
            if let Some(held) = link.held_session()
                && let Some(id) = held.session.clone()
                && !link.owes_deleted_messages()
            {
                let (entity, owner) = (held.entity.clone(), held.owner.clone());
                match broker.store.holds_session(entity, id.clone(), owner).await {
                    Ok(true) => {}
                    Ok(false) => lost.push((link.remote_handle, held, id)),
                    Err(error) => warn!(%error, "could not check a session lock"),
                }
            }
        }
        for (remote_handle, held, id) in lost {
            held_sessions.release(&held).await;
            let Some(link) = session.links_by_remote.remove(&remote_handle) else {
                continue;
            };
            let error = ServiceBusError::SessionLockLost(id);
            let detach = Performative::Detach(Detach {
                handle: link.local_handle,
                closed: true,
                error: Some(ErrorCondition::new(
                    error.amqp_condition(),
                    error.to_string(),
                )),
            });
            io.write_frame(&Frame::amqp(session.local_channel, detach.encode()))
                .await?;
        }
    }
    Ok(())
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn handle_attach<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    mut client_attach: Attach,
    held_sessions: &mut HeldSessions,
    conn_granted: &GrantedAccess,
) -> Result<(), AmqpError> {
    let local_handle = session.next_local_handle;
    session.next_local_handle = session.next_local_handle.saturating_add(1);
    let server_role = client_attach.role.opposite();

    let address = match server_role {
        Role::Receiver => client_attach
            .target
            .as_ref()
            .and_then(|t| t.address.as_deref()),
        Role::Sender => client_attach
            .source
            .as_ref()
            .and_then(|s| s.address.as_deref()),
    }
    .unwrap_or_default();

    let kind_res: Result<LinkKind, ServiceBusError> = if client_attach.is_coordinator
        && server_role == Role::Receiver
    {
        Ok(LinkKind::CoordinatorInbound)
    } else if server_role == Role::Receiver
        && let Some(dest_raw) = extract_transfer_destination(&client_attach)
    {
        attach_transfer_destination(broker, address, dest_raw).await
    } else {
        match EntityTarget::parse_amqp_address(address) {
            Ok(EntityTarget::Cbs) => match server_role {
                Role::Receiver => Ok(LinkKind::CbsInbound),
                Role::Sender => Ok(LinkKind::CbsOutbound {
                    reply_to: client_attach
                        .target
                        .as_ref()
                        .and_then(|t| t.address.clone()),
                    queued: VecDeque::new(),
                }),
            },
            Ok(EntityTarget::Queue { name, sub_queue }) => {
                match broker.store.queue_exists(name.clone()).await {
                    Ok(true) => match server_role {
                        Role::Receiver => Ok(LinkKind::QueueInbound { queue: name }),
                        Role::Sender => {
                            let mode = if client_attach.snd_settle_mode == Some(1) {
                                ReceiveMode::ReceiveAndDelete
                            } else {
                                ReceiveMode::PeekLock
                            };
                            attach_outbound_entity(
                                broker,
                                name,
                                sub_queue,
                                mode,
                                &mut client_attach,
                                held_sessions,
                                conn_granted,
                            )
                            .await
                        }
                    },
                    Ok(false) if server_role == Role::Receiver && sub_queue == SubQueue::Main => {
                        match broker.store.topic_exists(name.clone()).await {
                            Ok(true) => Ok(LinkKind::TopicInbound { topic: name }),
                            Ok(false) => Err(ServiceBusError::EntityNotFound(name.to_string())),
                            Err(err) => Err(err),
                        }
                    }
                    Ok(false) => Err(ServiceBusError::EntityNotFound(name.to_string())),
                    Err(err) => Err(err),
                }
            }
            Ok(EntityTarget::Subscription {
                topic,
                subscription,
                sub_queue,
            }) => match broker
                .store
                .subscription_exists(topic.clone(), subscription.clone())
                .await
            {
                Ok(true) if server_role == Role::Sender => {
                    let mode = if client_attach.snd_settle_mode == Some(1) {
                        ReceiveMode::ReceiveAndDelete
                    } else {
                        ReceiveMode::PeekLock
                    };
                    attach_outbound_entity(
                        broker,
                        subscription_storage_path(&topic, &subscription),
                        sub_queue,
                        mode,
                        &mut client_attach,
                        held_sessions,
                        conn_granted,
                    )
                    .await
                }
                Ok(true) => Err(ServiceBusError::InvalidArgument(
                    "cannot attach sender link directly to a subscription".to_owned(),
                )),
                Ok(false) => Err(ServiceBusError::EntityNotFound(address.to_owned())),
                Err(err) => Err(err),
            },
            Ok(EntityTarget::Management {
                entity: Some(name),
                sub_queue,
            }) => {
                let exists = match broker.store.receiver_entity_exists(name.clone()).await {
                    Ok(true) => Ok(true),
                    Ok(false) => broker.store.topic_exists(name.clone()).await,
                    Err(err) => Err(err),
                };
                match exists {
                    Ok(true) => match server_role {
                        Role::Receiver => Ok(LinkKind::ManagementInbound {
                            queue: name,
                            sub_queue,
                        }),
                        Role::Sender => Ok(LinkKind::ManagementOutbound {
                            reply_to: client_attach
                                .target
                                .as_ref()
                                .and_then(|t| t.address.clone()),
                            queued: VecDeque::new(),
                        }),
                    },
                    Ok(false) => Err(ServiceBusError::EntityNotFound(name.to_string())),
                    Err(err) => Err(err),
                }
            }
            Ok(EntityTarget::Management { entity: None, .. }) => {
                Err(ServiceBusError::EntityNotFound(address.to_owned()))
            }
            Err(err) => Err(err),
        }
    };

    let kind_res = kind_res.and_then(|kind| {
        if !broker.auth.as_ref().is_some_and(AuthContext::is_enforced) {
            return Ok(kind);
        }
        let permitted = match &kind {
            LinkKind::CbsInbound | LinkKind::CbsOutbound { .. } => true,
            LinkKind::CoordinatorInbound => {
                conn_granted.permits(Operation::Send) || conn_granted.permits(Operation::Listen)
            }
            LinkKind::QueueInbound { .. } | LinkKind::TopicInbound { .. } => {
                conn_granted.permits(Operation::Send)
            }
            LinkKind::QueueOutbound { .. } => conn_granted.permits(Operation::Listen),
            LinkKind::ManagementInbound { .. } | LinkKind::ManagementOutbound { .. } => {
                conn_granted.permits(Operation::Manage)
                    || conn_granted.permits(Operation::Send)
                    || conn_granted.permits(Operation::Listen)
            }
        };
        if permitted {
            Ok(kind)
        } else {
            Err(not_permitted())
        }
    });

    match kind_res {
        Ok(kind) => {
            let reply = Performative::Attach(Attach {
                name: client_attach.name.clone(),
                handle: local_handle,
                role: server_role,
                snd_settle_mode: client_attach.snd_settle_mode.or(Some(2)),
                rcv_settle_mode: client_attach.rcv_settle_mode.or(Some(0)),
                source: client_attach.source.clone(),
                target: client_attach.target.clone(),
                is_coordinator: client_attach.is_coordinator,
                initial_delivery_count: if server_role == Role::Sender {
                    Some(0)
                } else {
                    None
                },
                max_message_size: Some(broker.max_message_size as u64),
                properties: client_attach.properties.clone(),
            });
            write_frame(stream, &Frame::amqp(session.local_channel, reply.encode())).await?;

            let credit = if server_role == Role::Receiver {
                INITIAL_RECEIVER_CREDIT
            } else {
                0
            };
            session.links_by_remote.insert(
                client_attach.handle,
                LinkState {
                    local_handle,
                    remote_handle: client_attach.handle,
                    role: server_role,
                    delivery_count: client_attach.initial_delivery_count.unwrap_or(0),
                    credit,
                    kind,
                    pending: None,
                    outgoing: VecDeque::new(),
                },
            );

            // Grant credit immediately when the server is the Receiver.
            if server_role == Role::Receiver {
                let delivery_count = client_attach.initial_delivery_count.unwrap_or(0);
                let flow = Performative::Flow(session.flow(Some((
                    local_handle,
                    delivery_count,
                    INITIAL_RECEIVER_CREDIT,
                ))));
                write_frame(stream, &Frame::amqp(session.local_channel, flow.encode())).await?;
            }
        }
        Err(err) => {
            // AMQP 1.0 §2.6.3 link refusal: Attach with null terminus + Detach(closed=true, error).
            let reply = Performative::Attach(Attach {
                name: client_attach.name,
                handle: local_handle,
                role: server_role,
                snd_settle_mode: None,
                rcv_settle_mode: None,
                // The Go SDK looks for the error only if both are missing.
                source: None,
                target: None,
                is_coordinator: false,
                initial_delivery_count: if server_role == Role::Sender {
                    Some(0)
                } else {
                    None
                },
                max_message_size: None,
                properties: Vec::new(),
            });
            write_frame(stream, &Frame::amqp(session.local_channel, reply.encode())).await?;

            let detach = Performative::Detach(Detach {
                handle: local_handle,
                closed: true,
                error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
            });
            write_frame(stream, &Frame::amqp(session.local_channel, detach.encode())).await?;
        }
    }

    Ok(())
}

async fn handle_flow<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &mut SessionState,
    flow: Flow,
) -> Result<(), AmqpError> {
    session.renew_client_window(&flow);
    let mut drained = false;
    let link = match flow.handle {
        None => None,
        Some(remote_handle) => {
            let Some(link) = session.links_by_remote.get_mut(&remote_handle) else {
                return Ok(());
            };
            if link.role == Role::Sender {
                if let Some(new_credit) = flow.link_credit {
                    let remote_dc = flow.delivery_count.unwrap_or(link.delivery_count);
                    // Negative when the client lowered its credit below what is on the way.
                    let on_the_way = link.delivery_count.wrapping_sub(remote_dc).cast_signed();
                    let left = i64::from(new_credit) - i64::from(on_the_way);
                    link.credit = u32::try_from(left.max(0)).unwrap_or(u32::MAX);
                }
                // Also without credit: a client that asked before the last message arrived
                // still waits for the answer.
                if flow.drain {
                    link.delivery_count = link.delivery_count.wrapping_add(link.credit);
                    link.credit = 0;
                    drained = true;
                }
            }
            Some((link.local_handle, link.delivery_count, link.credit))
        }
    };
    if !drained && !flow.echo {
        return Ok(());
    }
    let mut reply = session.flow(link);
    if drained {
        reply.available = Some(0);
        reply.drain = true;
    }
    if let Some(remote_handle) = flow.handle
        && let Some(link) = session.links_by_remote.get_mut(&remote_handle)
        && !link.outgoing.is_empty()
    {
        link.outgoing.push_back(Outgoing::Flow(reply));
        return Ok(());
    }
    let reply = Performative::Flow(reply);
    write_frame(stream, &Frame::amqp(session.local_channel, reply.encode())).await
}

pub(crate) async fn write_frame<S: AsyncWrite + Unpin>(
    io: &mut ConnIo<S>,
    frame: &Frame,
) -> Result<(), AmqpError> {
    io.write_frame(frame).await
}

fn not_permitted() -> ServiceBusError {
    ServiceBusError::Unauthorized(
        "missing or insufficient CBS token for requested Service Bus link".to_owned(),
    )
}

async fn attach_outbound_entity(
    broker: &BrokerState,
    entity: EntityName,
    sub_queue: SubQueue,
    mode: ReceiveMode,
    client_attach: &mut Attach,
    held_sessions: &mut HeldSessions,
    conn_granted: &GrantedAccess,
) -> Result<LinkKind, ServiceBusError> {
    let enforced = broker.auth.as_ref().is_some_and(AuthContext::is_enforced);
    if enforced && !conn_granted.permits(Operation::Listen) {
        // Before it could lock a session.
        return Err(not_permitted());
    }
    let requires_session = if sub_queue == SubQueue::Main {
        broker.store.entity_requires_session(entity.clone()).await?
    } else {
        false
    };
    if !requires_session {
        return Ok(LinkKind::QueueOutbound {
            queue: entity,
            sub_queue,
            mode,
            session_id: None,
            session_owner: None,
        });
    }

    let filter_entry = client_attach.source.as_ref().and_then(|src| {
        src.filter
            .iter()
            .find(|(k, _)| k.as_str() == Some("com.microsoft:session-filter"))
            .map(|(_, v)| v.clone())
    });
    let Some(filter_val) = filter_entry else {
        return Err(ServiceBusError::SessionCannotBeLocked(format!(
            "entity `{entity}` requires a session receiver"
        )));
    };
    // The Go SDK sends the filter as a described value.
    let requested = match undescribed(filter_val) {
        Value::Null => None,
        Value::String(s) | Value::Symbol(s) => Some(s),
        _ => {
            return Err(ServiceBusError::InvalidArgument(
                "com.microsoft:session-filter must be string or null".to_owned(),
            ));
        }
    };
    let (locked_sid, link_owner, until_ms) = held_sessions
        .acquire(entity.clone(), requested, &client_attach.name)
        .await?;

    // Echo resolved session_id in Attach.source.filter and locked-until ticks in Attach.properties.
    let dotnet_ticks = until_ms
        .saturating_add(62_135_596_800_000)
        .saturating_mul(10_000);
    client_attach.properties = vec![(
        Value::Symbol("com.microsoft:locked-until-utc".to_owned()),
        Value::Long(dotnet_ticks),
    )];
    if let Some(src) = &mut client_attach.source {
        if let Some((_, val)) = src
            .filter
            .iter_mut()
            .find(|(k, _)| k.as_str() == Some("com.microsoft:session-filter"))
        {
            let locked = Value::String(locked_sid.clone());
            match val {
                Value::Described(_, inner) => **inner = locked,
                plain => *plain = locked,
            }
        } else {
            src.filter.push((
                Value::Symbol("com.microsoft:session-filter".to_owned()),
                Value::String(locked_sid.clone()),
            ));
        }
    }

    Ok(LinkKind::QueueOutbound {
        queue: entity,
        sub_queue,
        mode,
        session_id: Some(locked_sid),
        session_owner: Some(link_owner),
    })
}

fn undescribed(value: Value) -> Value {
    match value {
        Value::Described(_, inner) => *inner,
        plain => plain,
    }
}

fn extract_transfer_destination(attach: &Attach) -> Option<&str> {
    attach.properties.iter().find_map(|(k, v)| {
        if k.as_str() == Some("com.microsoft:transfer-destination-address") {
            v.as_str()
        } else {
            None
        }
    })
}

async fn attach_transfer_destination(
    broker: &BrokerState,
    via_address: &str,
    dest_address: &str,
) -> Result<LinkKind, ServiceBusError> {
    // Verify the transfer-via entity exists.
    match EntityTarget::parse_amqp_address(via_address)? {
        EntityTarget::Queue { name, .. } => {
            let exists = broker.store.queue_exists(name.clone()).await?
                || broker.store.topic_exists(name.clone()).await?;
            if !exists {
                return Err(ServiceBusError::EntityNotFound(name.to_string()));
            }
        }
        EntityTarget::Subscription {
            topic,
            subscription,
            ..
        } => {
            if !broker
                .store
                .subscription_exists(topic.clone(), subscription.clone())
                .await?
            {
                return Err(ServiceBusError::EntityNotFound(format!(
                    "{topic}/subscriptions/{subscription}"
                )));
            }
        }
        _ => return Err(ServiceBusError::EntityNotFound(via_address.to_owned())),
    }

    // Route transfers on this link straight to the declared destination queue or topic.
    match EntityTarget::parse_amqp_address(dest_address)? {
        EntityTarget::Queue {
            name,
            sub_queue: SubQueue::Main,
        } => {
            if broker.store.queue_exists(name.clone()).await? {
                Ok(LinkKind::QueueInbound { queue: name })
            } else if broker.store.topic_exists(name.clone()).await? {
                Ok(LinkKind::TopicInbound { topic: name })
            } else {
                Err(ServiceBusError::EntityNotFound(name.to_string()))
            }
        }
        _ => Err(ServiceBusError::EntityNotFound(dest_address.to_owned())),
    }
}
