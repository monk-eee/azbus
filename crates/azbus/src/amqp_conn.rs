//! Async AMQP 1.0 connection driver running on `arty` workers via `azuniverse-runtime`.

use crate::amqp_convert::{amqp_to_new_message, broker_to_amqp_message};
use crate::auth::{AuthContext, GrantedAccess, Operation};
use crate::cassette::{CassetteRecorder, ConnectionRecorder, FrameDir};
use crate::management::handle_management_request;
use crate::store::BrokerStore;
use crate::store_tx::StagedTxOp;
use crate::wire::{
    EntityName, EntityTarget, LockToken, ReceiveMode, ServiceBusError, SubQueue,
    subscription_storage_path,
};
use azbus_amqp::{
    AmqpError, AmqpMessage, Attach, Begin, CbsRequest, DeliveryState, Detach, Disposition,
    ErrorCondition, Flow, Frame, FrameType, MAX_FRAME_SIZE, MessageBody, Open, Performative,
    ProtocolHeader, Role, SaslCode, SaslFrame, TransactionCommand, Transfer, Value,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::Notify;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

const DEFAULT_MAX_FRAME_SIZE: u32 = 262_144;
const INITIAL_RECEIVER_CREDIT: u32 = 1000;
const SESSION_WINDOW: u32 = 2048;

/// Shared broker state accessible by every AMQP connection task.
#[derive(Clone)]
pub struct BrokerState {
    pub store: BrokerStore,
    pub container_id: String,
    pub notify: Arc<Notify>,
    pub recorder: Option<Arc<CassetteRecorder>>,
    pub auth: Option<AuthContext>,
}

impl BrokerState {
    pub fn new(store: BrokerStore, container_id: impl Into<String>) -> Self {
        Self {
            store,
            container_id: container_id.into(),
            notify: Arc::new(Notify::new()),
            recorder: None,
            auth: None,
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

    pub fn notify_waiters(&self) {
        self.notify.notify_waiters();
    }
}

struct ConnIo<S> {
    stream: S,
    rec: Option<ConnectionRecorder>,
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

    async fn read_frame_or_eof(&mut self, max_frame_size: u32) -> Result<Option<Frame>, AmqpError> {
        let mut header = [0u8; 8];
        let first = self
            .stream
            .read(&mut header[..1])
            .await
            .map_err(|_| AmqpError::Truncated)?;
        if first == 0 {
            return Ok(None);
        }
        self.stream
            .read_exact(&mut header[1..])
            .await
            .map_err(|_| AmqpError::Truncated)?;
        let total_size = Frame::validate_header_size(header, max_frame_size)?;
        let mut payload = vec![0u8; total_size - 8];
        if !payload.is_empty() {
            self.stream
                .read_exact(&mut payload)
                .await
                .map_err(|_| AmqpError::Truncated)?;
        }
        let frame = Frame::decode_parts(header, &payload, max_frame_size)?;
        if let Some(rec) = &self.rec {
            rec.record_frame(FrameDir::C2s, &frame);
        }
        Ok(Some(frame))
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
        self.stream.flush().await.map_err(|_| AmqpError::Truncated)
    }
}

#[derive(Debug, Clone)]
enum LinkKind {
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
    },
}

#[derive(Debug)]
struct LinkState {
    local_handle: u32,
    remote_handle: u32,
    role: Role,
    delivery_count: u32,
    credit: u32,
    kind: LinkKind,
}

#[derive(Debug)]
struct PendingTransfer {
    handle: u32,
    delivery_id: u32,
    message_format: u32,
    settled: bool,
    state: Option<DeliveryState>,
    payload: Vec<u8>,
}

#[derive(Debug, Clone)]
struct UnsettledDelivery {
    queue: EntityName,
    sub_queue: SubQueue,
    lock_token: LockToken,
}

struct SessionState {
    local_channel: u16,
    next_incoming_id: u32,
    next_outgoing_id: u32,
    next_local_handle: u32,
    links_by_remote: BTreeMap<u32, LinkState>,
    pending_transfer: Option<PendingTransfer>,
    unsettled: BTreeMap<u32, UnsettledDelivery>,
}

impl SessionState {
    fn new(local_channel: u16, remote_next_outgoing_id: u32) -> Self {
        Self {
            local_channel,
            next_incoming_id: remote_next_outgoing_id,
            next_outgoing_id: 1,
            next_local_handle: 0,
            links_by_remote: BTreeMap::new(),
            pending_transfer: None,
            unsettled: BTreeMap::new(),
        }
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
    let mut io = ConnIo { stream, rec };
    let mut held_sessions: Vec<(EntityName, String)> = Vec::new();
    let result = serve_connection_inner(&mut io, &broker, &conn_owner, &mut held_sessions).await;
    for (entity, sid) in held_sessions {
        let _ = broker
            .store
            .release_session_lock(entity, sid, conn_owner.clone())
            .await;
    }
    if let Some(recorder) = &broker.recorder {
        let _ = recorder.flush();
    }
    result
}

async fn serve_connection_inner<S>(
    io: &mut ConnIo<S>,
    broker: &BrokerState,
    conn_owner: &str,
    held_sessions: &mut Vec<(EntityName, String)>,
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
    let mut conn_granted = if broker.auth.as_ref().is_some_and(AuthContext::is_enforced) {
        GrantedAccess::default()
    } else {
        GrantedAccess::full()
    };

    loop {
        let notified = broker.notify.notified();
        tokio::pin!(notified);

        // Drain any ready deliveries before waiting on the socket.
        pump_deliveries(io, broker, &mut sessions, &mut next_delivery_tag_seq).await?;

        let has_waiting_receiver = sessions.values().any(|s| {
            s.links_by_remote
                .values()
                .any(|l| l.credit > 0 && matches!(l.kind, LinkKind::QueueOutbound { .. }))
        });

        let frame_opt = tokio::select! {
            res = io.read_frame_or_eof(negotiated_max_frame) => res?,
            () = &mut notified => {
                pump_deliveries(
                    io,
                    broker,
                    &mut sessions,
                    &mut next_delivery_tag_seq,
                )
                .await?;
                continue;
            }
            () = tokio::time::sleep(Duration::from_millis(250)), if has_waiting_receiver => {
                // Re-check due scheduled messages and expired locks for waiting receivers.
                continue;
            }
        };

        let Some(frame) = frame_opt else {
            return Ok(());
        };
        if frame.body.is_empty() {
            // Empty heartbeat frame: ignore.
            continue;
        }
        let perf = Performative::decode(&frame.body)?;
        match perf {
            Performative::Open(client_open) => {
                negotiated_max_frame = client_open
                    .max_frame_size
                    .clamp(512, MAX_FRAME_SIZE)
                    .min(DEFAULT_MAX_FRAME_SIZE);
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
                sessions.insert(
                    channel,
                    SessionState::new(channel, client_begin.next_outgoing_id),
                );
                let reply = Performative::Begin(Begin {
                    remote_channel: Some(channel),
                    next_outgoing_id: 1,
                    incoming_window: SESSION_WINDOW,
                    outgoing_window: SESSION_WINDOW,
                    handle_max: 255,
                });
                io.write_frame(&Frame::amqp(channel, reply.encode()))
                    .await?;
            }
            Performative::Attach(attach) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_attach(
                        io,
                        broker,
                        session,
                        attach,
                        conn_owner,
                        held_sessions,
                        &conn_granted,
                    )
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
                    if let LinkKind::QueueOutbound {
                        queue,
                        session_id: Some(sid),
                        ..
                    } = &link.kind
                    {
                        let _ = broker
                            .store
                            .release_session_lock(queue.clone(), sid.clone(), conn_owner.to_owned())
                            .await;
                        held_sessions.retain(|(q, s)| !(q == queue && s == sid));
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
                sessions.remove(&frame.channel);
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

async fn handle_attach<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    mut client_attach: Attach,
    conn_owner: &str,
    held_sessions: &mut Vec<(EntityName, String)>,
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

    let kind_res: Result<LinkKind, ServiceBusError> =
        if client_attach.is_coordinator && server_role == Role::Receiver {
            Ok(LinkKind::CoordinatorInbound)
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
                                    conn_owner,
                                    held_sessions,
                                )
                                .await
                            }
                        },
                        Ok(false) => {
                            if server_role == Role::Receiver
                                && sub_queue == SubQueue::Main
                                && broker
                                    .store
                                    .topic_exists(name.clone())
                                    .await
                                    .unwrap_or(false)
                            {
                                Ok(LinkKind::TopicInbound { topic: name })
                            } else {
                                Err(ServiceBusError::EntityNotFound(name.to_string()))
                            }
                        }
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
                            conn_owner,
                            held_sessions,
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
            Err(ServiceBusError::Unauthorized(
                "missing or insufficient CBS token for requested Service Bus link".to_owned(),
            ))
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
                max_message_size: Some(262_144),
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
                },
            );

            // Grant credit immediately when the server is the Receiver.
            if server_role == Role::Receiver {
                let flow = Performative::Flow(Flow {
                    next_incoming_id: Some(session.next_incoming_id),
                    incoming_window: SESSION_WINDOW,
                    next_outgoing_id: session.next_outgoing_id,
                    outgoing_window: SESSION_WINDOW,
                    handle: Some(local_handle),
                    delivery_count: Some(client_attach.initial_delivery_count.unwrap_or(0)),
                    link_credit: Some(INITIAL_RECEIVER_CREDIT),
                    available: None,
                    drain: false,
                    echo: false,
                });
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
                source: if server_role == Role::Sender {
                    None
                } else {
                    client_attach.source
                },
                target: if server_role == Role::Receiver {
                    None
                } else {
                    client_attach.target
                },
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
    let Some(remote_handle) = flow.handle else {
        return Ok(());
    };
    let Some(link) = session.links_by_remote.get_mut(&remote_handle) else {
        return Ok(());
    };
    if link.role == Role::Sender {
        if let Some(new_credit) = flow.link_credit {
            let remote_dc = flow.delivery_count.unwrap_or(link.delivery_count);
            let limit = remote_dc.wrapping_add(new_credit);
            link.credit = limit.wrapping_sub(link.delivery_count);
        }
        if flow.drain && link.credit > 0 {
            link.delivery_count = link.delivery_count.wrapping_add(link.credit);
            link.credit = 0;
            let echo = Performative::Flow(Flow {
                next_incoming_id: Some(session.next_incoming_id),
                incoming_window: SESSION_WINDOW,
                next_outgoing_id: session.next_outgoing_id,
                outgoing_window: SESSION_WINDOW,
                handle: Some(link.local_handle),
                delivery_count: Some(link.delivery_count),
                link_credit: Some(0),
                available: Some(0),
                drain: true,
                echo: false,
            });
            write_frame(stream, &Frame::amqp(session.local_channel, echo.encode())).await?;
        } else if flow.echo {
            let echo = Performative::Flow(Flow {
                next_incoming_id: Some(session.next_incoming_id),
                incoming_window: SESSION_WINDOW,
                next_outgoing_id: session.next_outgoing_id,
                outgoing_window: SESSION_WINDOW,
                handle: Some(link.local_handle),
                delivery_count: Some(link.delivery_count),
                link_credit: Some(link.credit),
                available: None,
                drain: false,
                echo: false,
            });
            write_frame(stream, &Frame::amqp(session.local_channel, echo.encode())).await?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_transfer<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    tx: Transfer,
    transactions: &mut BTreeMap<Vec<u8>, Vec<StagedTxOp>>,
    next_txn_seq: &mut u64,
    conn_granted: &mut GrantedAccess,
) -> Result<(), AmqpError> {
    session.next_incoming_id = session.next_incoming_id.wrapping_add(1);

    // Reassemble multi-frame transfers (`more = true`).
    let completed = if let Some(mut pending) = session.pending_transfer.take() {
        pending.payload.extend_from_slice(&tx.payload);
        if tx.more {
            session.pending_transfer = Some(pending);
            return Ok(());
        }
        pending
    } else {
        let delivery_id = tx
            .delivery_id
            .unwrap_or_else(|| session.next_incoming_id.wrapping_sub(1));
        let pending = PendingTransfer {
            handle: tx.handle,
            delivery_id,
            message_format: tx.message_format,
            settled: tx.settled,
            state: tx.state,
            payload: tx.payload,
        };
        if tx.more {
            session.pending_transfer = Some(pending);
            return Ok(());
        }
        pending
    };

    let (link_kind, local_handle, replenish_flow) = {
        let Some(link) = session.links_by_remote.get_mut(&completed.handle) else {
            return Ok(());
        };
        link.delivery_count = link.delivery_count.wrapping_add(1);
        link.credit = link.credit.saturating_sub(1);
        let need_replenish = link.credit < 250;
        if need_replenish {
            link.credit = INITIAL_RECEIVER_CREDIT;
        }
        (
            link.kind.clone(),
            link.local_handle,
            need_replenish.then_some((link.delivery_count, link.credit)),
        )
    };

    let tx_id = match &completed.state {
        Some(DeliveryState::Transactional { txn_id, .. }) => Some(txn_id.clone()),
        _ => None,
    };

    let outcome = match link_kind {
        LinkKind::CoordinatorInbound => {
            let msg = AmqpMessage::decode(&completed.payload)?;
            match msg.body {
                MessageBody::Value(val) => match TransactionCommand::from_value(&val) {
                    Some(TransactionCommand::Declare) => {
                        let seq = *next_txn_seq;
                        *next_txn_seq = next_txn_seq.wrapping_add(1);
                        let txn_id = format!("azbus-txn-{seq:08x}").into_bytes();
                        transactions.insert(txn_id.clone(), Vec::new());
                        DeliveryState::Declared { txn_id }
                    }
                    Some(TransactionCommand::Discharge { txn_id, fail }) => {
                        let Some(ops) = transactions.remove(&txn_id) else {
                            return send_transfer_reply(
                                stream,
                                session,
                                &completed,
                                DeliveryState::Rejected {
                                    error: Some(ErrorCondition::new(
                                        "amqp:transaction:unknown-id",
                                        "unknown transaction id",
                                    )),
                                },
                                local_handle,
                                replenish_flow,
                            )
                            .await;
                        };
                        if fail {
                            // Rollback: staged ops discarded.
                            DeliveryState::Accepted
                        } else {
                            match broker.store.commit_transaction(ops).await {
                                Ok(()) => {
                                    broker.notify_waiters();
                                    DeliveryState::Accepted
                                }
                                Err(err) => DeliveryState::Rejected {
                                    error: Some(ErrorCondition::new(
                                        err.amqp_condition(),
                                        err.to_string(),
                                    )),
                                },
                            }
                        }
                    }
                    None => DeliveryState::Rejected {
                        error: Some(ErrorCondition::new(
                            "amqp:invalid-field",
                            "expected Declare or Discharge coordinator command",
                        )),
                    },
                },
                _ => DeliveryState::Rejected {
                    error: Some(ErrorCondition::new(
                        "amqp:invalid-field",
                        "coordinator message body must be an AMQP value",
                    )),
                },
            }
        }
        LinkKind::CbsInbound => {
            let msg = AmqpMessage::decode(&completed.payload)?;
            let req = CbsRequest::from_message(&msg)?;
            let (code, desc) = match &broker.auth {
                Some(auth) if auth.is_enforced() => {
                    let token_str = match &msg.body {
                        MessageBody::Value(Value::String(s)) => s.clone(),
                        MessageBody::Data(chunks) => {
                            let bytes: Vec<u8> =
                                chunks.iter().flat_map(|c| c.iter().copied()).collect();
                            String::from_utf8_lossy(&bytes).into_owned()
                        }
                        _ => String::new(),
                    };
                    match auth.authenticate_cbs(req.token_type.as_deref().unwrap_or(""), &token_str)
                    {
                        Ok(grant) => {
                            conn_granted.merge(&grant);
                            (200, "OK")
                        }
                        Err(crate::auth::AuthFailure::Unauthorized(reason)) => (401, reason),
                        Err(crate::auth::AuthFailure::Forbidden(reason)) => (403, reason),
                    }
                }
                _ => (200, "OK"),
            };
            let resp_bytes = req.response(code, desc).encode();
            if let Some(reply_link) = find_cbs_outbound_mut(session, req.reply_to.as_deref())
                && let LinkKind::CbsOutbound { queued, .. } = &mut reply_link.kind
            {
                queued.push_back(resp_bytes);
            }
            DeliveryState::Accepted
        }
        LinkKind::ManagementInbound { queue, sub_queue } => {
            let msg = AmqpMessage::decode(&completed.payload)?;
            let resp_bytes = handle_management_request(broker, &queue, sub_queue, &msg)
                .await
                .encode();
            let reply_to = msg.properties.as_ref().and_then(|p| p.reply_to.as_deref());
            if let Some(reply_link) = find_management_outbound_mut(session, reply_to)
                && let LinkKind::ManagementOutbound { queued, .. } = &mut reply_link.kind
            {
                queued.push_back(resp_bytes);
            }
            DeliveryState::Accepted
        }
        LinkKind::QueueInbound { queue } => {
            let messages =
                AmqpMessage::decode_transfer_payload(completed.message_format, &completed.payload)?;
            let domain_msgs: Vec<_> = messages.iter().map(amqp_to_new_message).collect();
            if let Some(txn_id) = tx_id {
                if let Some(staged) = transactions.get_mut(&txn_id) {
                    staged.push(StagedTxOp::EnqueueQueue {
                        queue,
                        messages: domain_msgs,
                    });
                    DeliveryState::Transactional {
                        txn_id,
                        outcome: Some(Box::new(DeliveryState::Accepted)),
                    }
                } else {
                    DeliveryState::Rejected {
                        error: Some(ErrorCondition::new(
                            "amqp:transaction:unknown-id",
                            "unknown transaction id",
                        )),
                    }
                }
            } else {
                match broker.store.enqueue(queue, domain_msgs).await {
                    Ok(_) => {
                        broker.notify_waiters();
                        DeliveryState::Accepted
                    }
                    Err(err) => DeliveryState::Rejected {
                        error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
                    },
                }
            }
        }
        LinkKind::TopicInbound { topic } => {
            let messages =
                AmqpMessage::decode_transfer_payload(completed.message_format, &completed.payload)?;
            let domain_msgs: Vec<_> = messages.iter().map(amqp_to_new_message).collect();
            if let Some(txn_id) = tx_id {
                if let Some(staged) = transactions.get_mut(&txn_id) {
                    staged.push(StagedTxOp::PublishTopic {
                        topic,
                        messages: domain_msgs,
                    });
                    DeliveryState::Transactional {
                        txn_id,
                        outcome: Some(Box::new(DeliveryState::Accepted)),
                    }
                } else {
                    DeliveryState::Rejected {
                        error: Some(ErrorCondition::new(
                            "amqp:transaction:unknown-id",
                            "unknown transaction id",
                        )),
                    }
                }
            } else {
                match broker.store.publish_to_topic(topic, domain_msgs).await {
                    Ok(_) => {
                        broker.notify_waiters();
                        DeliveryState::Accepted
                    }
                    Err(err) => DeliveryState::Rejected {
                        error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
                    },
                }
            }
        }
        LinkKind::CbsOutbound { .. }
        | LinkKind::ManagementOutbound { .. }
        | LinkKind::QueueOutbound { .. } => DeliveryState::Rejected {
            error: Some(ErrorCondition::new(
                "amqp:not-allowed",
                "transfer received on outbound link",
            )),
        },
    };

    send_transfer_reply(
        stream,
        session,
        &completed,
        outcome,
        local_handle,
        replenish_flow,
    )
    .await
}

async fn send_transfer_reply<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &SessionState,
    completed: &PendingTransfer,
    outcome: DeliveryState,
    local_handle: u32,
    replenish_flow: Option<(u32, u32)>,
) -> Result<(), AmqpError> {
    if !completed.settled {
        let disp = Performative::Disposition(Disposition {
            role: Role::Receiver,
            first: completed.delivery_id,
            last: Some(completed.delivery_id),
            settled: true,
            state: Some(outcome),
        });
        write_frame(stream, &Frame::amqp(session.local_channel, disp.encode())).await?;
    }

    if let Some((dc, credit)) = replenish_flow {
        let flow = Performative::Flow(Flow {
            next_incoming_id: Some(session.next_incoming_id),
            incoming_window: SESSION_WINDOW,
            next_outgoing_id: session.next_outgoing_id,
            outgoing_window: SESSION_WINDOW,
            handle: Some(local_handle),
            delivery_count: Some(dc),
            link_credit: Some(credit),
            available: None,
            drain: false,
            echo: false,
        });
        write_frame(stream, &Frame::amqp(session.local_channel, flow.encode())).await?;
    }

    Ok(())
}

async fn handle_disposition<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    disp: Disposition,
    transactions: &mut BTreeMap<Vec<u8>, Vec<StagedTxOp>>,
) -> Result<(), AmqpError> {
    let last = disp.last.unwrap_or(disp.first);
    let (txn_id, effective_state) = match disp.state.clone() {
        Some(DeliveryState::Transactional { txn_id, outcome }) => {
            (Some(txn_id), outcome.map(|o| *o))
        }
        other => (None, other),
    };

    let mut delivery_id = disp.first;
    let mut settlement_error: Option<ServiceBusError> = None;
    loop {
        if let Some(entry) = session.unsettled.remove(&delivery_id) {
            if let Some(ref tid) = txn_id {
                if let Some(staged) = transactions.get_mut(tid) {
                    match &effective_state {
                        Some(DeliveryState::Accepted) => staged.push(StagedTxOp::Complete {
                            queue: entry.queue,
                            sub_queue: entry.sub_queue,
                            lock_token: entry.lock_token,
                        }),
                        Some(DeliveryState::Modified {
                            undeliverable_here: true,
                            ..
                        }) => staged.push(StagedTxOp::Defer {
                            queue: entry.queue,
                            sub_queue: entry.sub_queue,
                            lock_token: entry.lock_token,
                        }),
                        Some(DeliveryState::Released | DeliveryState::Modified { .. }) => {
                            staged.push(StagedTxOp::Abandon {
                                queue: entry.queue,
                                sub_queue: entry.sub_queue,
                                lock_token: entry.lock_token,
                            });
                        }
                        Some(DeliveryState::Rejected { error }) => {
                            let (reason, description) = extract_dlq_reason(error.as_ref());
                            staged.push(StagedTxOp::DeadLetter {
                                queue: entry.queue,
                                sub_queue: entry.sub_queue,
                                lock_token: entry.lock_token,
                                reason,
                                description,
                            });
                        }
                        _ => {}
                    }
                } else if settlement_error.is_none() {
                    settlement_error = Some(ServiceBusError::InvalidArgument(
                        "unknown transaction id".to_owned(),
                    ));
                }
            } else {
                let outcome = match &effective_state {
                    Some(DeliveryState::Accepted) => {
                        broker
                            .store
                            .complete(entry.queue, entry.sub_queue, entry.lock_token)
                            .await
                    }
                    Some(DeliveryState::Modified {
                        undeliverable_here: true,
                        ..
                    }) => {
                        broker
                            .store
                            .defer(entry.queue, entry.sub_queue, entry.lock_token)
                            .await
                    }
                    Some(DeliveryState::Released | DeliveryState::Modified { .. }) => {
                        let res = broker
                            .store
                            .abandon(entry.queue, entry.sub_queue, entry.lock_token)
                            .await;
                        if res.is_ok() {
                            broker.notify_waiters();
                        }
                        res
                    }
                    Some(DeliveryState::Rejected { error }) => {
                        let (reason, description) = extract_dlq_reason(error.as_ref());
                        let res = broker
                            .store
                            .dead_letter(
                                entry.queue,
                                entry.sub_queue,
                                entry.lock_token,
                                reason,
                                description,
                            )
                            .await;
                        if res.is_ok() {
                            broker.notify_waiters();
                        }
                        res
                    }
                    _ => Ok(()),
                };
                if let Err(err) = outcome
                    && settlement_error.is_none()
                {
                    settlement_error = Some(err);
                }
            }
        }
        if delivery_id >= last {
            break;
        }
        delivery_id = delivery_id.saturating_add(1);
    }

    if !disp.settled {
        let base_state = match settlement_error {
            None => match effective_state {
                Some(DeliveryState::Rejected { .. }) => DeliveryState::Rejected { error: None },
                Some(DeliveryState::Released) => DeliveryState::Released,
                Some(DeliveryState::Modified {
                    delivery_failed,
                    undeliverable_here,
                    ..
                }) => DeliveryState::Modified {
                    delivery_failed,
                    undeliverable_here,
                    message_annotations: Vec::new(),
                },
                _ => DeliveryState::Accepted,
            },
            Some(err) => DeliveryState::Rejected {
                error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
            },
        };
        let reply_state = match txn_id {
            Some(tid) => DeliveryState::Transactional {
                txn_id: tid,
                outcome: Some(Box::new(base_state)),
            },
            None => base_state,
        };
        let reply = Performative::Disposition(Disposition {
            role: Role::Sender,
            first: disp.first,
            last: Some(last),
            settled: true,
            state: Some(reply_state),
        });
        write_frame(stream, &Frame::amqp(session.local_channel, reply.encode())).await?;
    }
    Ok(())
}

fn extract_dlq_reason(error: Option<&ErrorCondition>) -> (String, String) {
    let reason = error
        .and_then(|e| {
            e.info
                .iter()
                .find(|(k, _)| k.as_str() == Some("DeadLetterReason"))
                .and_then(|(_, v)| v.as_str())
        })
        .unwrap_or("DeadLettered")
        .to_owned();
    let description = error
        .and_then(|e| {
            e.info
                .iter()
                .find(|(k, _)| k.as_str() == Some("DeadLetterErrorDescription"))
                .and_then(|(_, v)| v.as_str())
                .or(e.description.as_deref())
        })
        .unwrap_or("")
        .to_owned();
    (reason, description)
}

async fn pump_deliveries<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    sessions: &mut BTreeMap<u16, SessionState>,
    next_tag: &mut u64,
) -> Result<(), AmqpError> {
    for session in sessions.values_mut() {
        let remote_handles: Vec<u32> = session.links_by_remote.keys().copied().collect();
        for remote_handle in remote_handles {
            // 1. Flush queued `$cbs` or `$management` responses whenever credit > 0.
            let reply_payloads: Vec<(u32, Vec<u8>)> = {
                let mut out = Vec::new();
                if let Some(link) = session.links_by_remote.get_mut(&remote_handle)
                    && let LinkKind::CbsOutbound { queued, .. }
                    | LinkKind::ManagementOutbound { queued, .. } = &mut link.kind
                {
                    while link.credit > 0 {
                        let Some(payload) = queued.pop_front() else {
                            break;
                        };
                        link.credit = link.credit.saturating_sub(1);
                        link.delivery_count = link.delivery_count.wrapping_add(1);
                        out.push((link.local_handle, payload));
                    }
                }
                out
            };
            for (local_handle, payload) in reply_payloads {
                let delivery_id = session.next_outgoing_id;
                session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
                let tag = next_tag.to_be_bytes().to_vec();
                *next_tag = next_tag.wrapping_add(1);
                let tx = Performative::Transfer(Transfer {
                    handle: local_handle,
                    delivery_id: Some(delivery_id),
                    delivery_tag: Some(tag),
                    message_format: 0,
                    settled: true,
                    more: false,
                    state: None,
                    payload,
                });
                write_frame(stream, &Frame::amqp(session.local_channel, tx.encode())).await?;
            }

            // 2. Deliver ready queue messages for QueueOutbound links with credit > 0.
            let queue_pull = session
                .links_by_remote
                .get(&remote_handle)
                .and_then(|link| {
                    if link.credit == 0 {
                        return None;
                    }
                    if let LinkKind::QueueOutbound {
                        queue,
                        sub_queue,
                        mode,
                        session_id,
                    } = &link.kind
                    {
                        Some((
                            link.local_handle,
                            queue.clone(),
                            *sub_queue,
                            *mode,
                            session_id.clone(),
                            (link.credit as usize).min(32),
                        ))
                    } else {
                        None
                    }
                });

            if let Some((local_handle, queue, sub_queue, mode, session_id, limit)) = queue_pull {
                let recv_res = match session_id {
                    Some(sid) => {
                        broker
                            .store
                            .receive_for_session(queue.clone(), sub_queue, sid, mode, limit)
                            .await
                    }
                    None => {
                        broker
                            .store
                            .receive(queue.clone(), sub_queue, mode, limit)
                            .await
                    }
                };
                if let Ok(messages) = recv_res {
                    for msg in messages {
                        let delivery_id = session.next_outgoing_id;
                        session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
                        if let Some(link) = session.links_by_remote.get_mut(&remote_handle) {
                            link.credit = link.credit.saturating_sub(1);
                            link.delivery_count = link.delivery_count.wrapping_add(1);
                        }
                        let (delivery_tag, settled) = match (mode, msg.lock_token) {
                            (ReceiveMode::PeekLock, Some(token)) => {
                                session.unsettled.insert(
                                    delivery_id,
                                    UnsettledDelivery {
                                        queue: queue.clone(),
                                        sub_queue,
                                        lock_token: token,
                                    },
                                );
                                (token.as_bytes().to_vec(), false)
                            }
                            _ => {
                                let tag = next_tag.to_be_bytes().to_vec();
                                *next_tag = next_tag.wrapping_add(1);
                                (tag, true)
                            }
                        };
                        let payload = broker_to_amqp_message(&msg).encode();
                        let tx = Performative::Transfer(Transfer {
                            handle: local_handle,
                            delivery_id: Some(delivery_id),
                            delivery_tag: Some(delivery_tag),
                            message_format: 0,
                            settled,
                            more: false,
                            state: None,
                            payload,
                        });
                        write_frame(stream, &Frame::amqp(session.local_channel, tx.encode()))
                            .await?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn find_cbs_outbound_mut<'a>(
    session: &'a mut SessionState,
    reply_to: Option<&str>,
) -> Option<&'a mut LinkState> {
    if let Some(target) = reply_to {
        let found = session
            .links_by_remote
            .values()
            .find(|l| matches!(&l.kind, LinkKind::CbsOutbound { reply_to: Some(r), .. } if r == target))
            .map(|l| l.remote_handle);
        if let Some(h) = found {
            return session.links_by_remote.get_mut(&h);
        }
    }
    let fallback = session
        .links_by_remote
        .values()
        .find(|l| matches!(l.kind, LinkKind::CbsOutbound { .. }))
        .map(|l| l.remote_handle)?;
    session.links_by_remote.get_mut(&fallback)
}

async fn write_frame<S: AsyncWrite + Unpin>(
    io: &mut ConnIo<S>,
    frame: &Frame,
) -> Result<(), AmqpError> {
    io.write_frame(frame).await
}

fn find_management_outbound_mut<'a>(
    session: &'a mut SessionState,
    reply_to: Option<&str>,
) -> Option<&'a mut LinkState> {
    if let Some(target) = reply_to {
        let found = session
            .links_by_remote
            .values()
            .find(|l| matches!(&l.kind, LinkKind::ManagementOutbound { reply_to: Some(r), .. } if r == target))
            .map(|l| l.remote_handle);
        if let Some(h) = found {
            return session.links_by_remote.get_mut(&h);
        }
    }
    let fallback = session
        .links_by_remote
        .values()
        .find(|l| matches!(l.kind, LinkKind::ManagementOutbound { .. }))
        .map(|l| l.remote_handle)?;
    session.links_by_remote.get_mut(&fallback)
}

async fn attach_outbound_entity(
    broker: &BrokerState,
    entity: EntityName,
    sub_queue: SubQueue,
    mode: ReceiveMode,
    client_attach: &mut Attach,
    conn_owner: &str,
    held_sessions: &mut Vec<(EntityName, String)>,
) -> Result<LinkKind, ServiceBusError> {
    let requires_session = if sub_queue == SubQueue::Main {
        broker
            .store
            .entity_requires_session(entity.clone())
            .await
            .unwrap_or(false)
    } else {
        false
    };
    if !requires_session {
        return Ok(LinkKind::QueueOutbound {
            queue: entity,
            sub_queue,
            mode,
            session_id: None,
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
    let requested = match filter_val {
        Value::Null => None,
        Value::String(s) | Value::Symbol(s) => Some(s),
        _ => {
            return Err(ServiceBusError::InvalidArgument(
                "com.microsoft:session-filter must be string or null".to_owned(),
            ));
        }
    };
    let (locked_sid, until_ms) = broker
        .store
        .acquire_session_lock(entity.clone(), requested, conn_owner.to_owned())
        .await?;
    held_sessions.push((entity.clone(), locked_sid.clone()));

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
            *val = Value::String(locked_sid.clone());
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
    })
}
