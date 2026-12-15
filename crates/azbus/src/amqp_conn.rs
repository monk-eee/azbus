//! Async AMQP 1.0 connection driver running on `arty` workers via `azuniverse-runtime`.

use crate::amqp_convert::{amqp_to_new_message, broker_to_amqp_message};
use crate::store::BrokerStore;
use crate::wire::{EntityName, EntityTarget, LockToken, ReceiveMode, ServiceBusError, SubQueue};
use azbus_amqp::{
    AmqpError, AmqpMessage, Attach, Begin, CbsRequest, DeliveryState, Detach, Disposition,
    ErrorCondition, Flow, Frame, FrameType, MAX_FRAME_SIZE, MessageBody, MessageProperties, Open,
    Performative, ProtocolHeader, Role, SaslCode, SaslFrame, Transfer, Value,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::Notify;

const DEFAULT_MAX_FRAME_SIZE: u32 = 262_144;
const INITIAL_RECEIVER_CREDIT: u32 = 1000;
const SESSION_WINDOW: u32 = 2048;

/// Shared broker state accessible by every AMQP connection task.
#[derive(Clone)]
pub struct BrokerState {
    pub store: BrokerStore,
    pub container_id: String,
    pub notify: Arc<Notify>,
}

impl BrokerState {
    pub fn new(store: BrokerStore, container_id: impl Into<String>) -> Self {
        Self {
            store,
            container_id: container_id.into(),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn notify_waiters(&self) {
        self.notify.notify_waiters();
    }
}

#[derive(Debug, Clone)]
enum LinkKind {
    CbsInbound,
    CbsOutbound {
        reply_to: Option<String>,
        queued: VecDeque<Vec<u8>>,
    },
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
    QueueOutbound {
        queue: EntityName,
        sub_queue: SubQueue,
        mode: ReceiveMode,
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
pub async fn serve_connection<S>(mut stream: S, broker: BrokerState) -> Result<(), AmqpError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut negotiated_max_frame = DEFAULT_MAX_FRAME_SIZE;

    // 1. Optional SASL security layer negotiation, followed by AMQP 1.0 header.
    let first_header = read_protocol_header(&mut stream).await?;
    match first_header {
        ProtocolHeader::Sasl => {
            write_all(&mut stream, &ProtocolHeader::Sasl.as_bytes()).await?;
            let mechs = Frame::sasl(SaslFrame::default_mechanisms().encode());
            write_frame(&mut stream, &mechs).await?;

            let init_frame = read_frame(&mut stream, negotiated_max_frame).await?;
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
            write_frame(&mut stream, &outcome).await?;
            if code != SaslCode::Ok {
                return Ok(());
            }

            let amqp_header = read_protocol_header(&mut stream).await?;
            if amqp_header != ProtocolHeader::Amqp {
                return Err(AmqpError::InvalidProtocolHeader(amqp_header.as_bytes()));
            }
            write_all(&mut stream, &ProtocolHeader::Amqp.as_bytes()).await?;
        }
        ProtocolHeader::Amqp => {
            write_all(&mut stream, &ProtocolHeader::Amqp.as_bytes()).await?;
        }
    }

    // 2. Main AMQP frame + delivery pump loop.
    let mut sessions: BTreeMap<u16, SessionState> = BTreeMap::new();
    let mut next_delivery_tag_seq: u64 = 1;

    loop {
        let notified = broker.notify.notified();
        tokio::pin!(notified);

        // Drain any ready deliveries before waiting on the socket.
        pump_deliveries(
            &mut stream,
            &broker,
            &mut sessions,
            &mut next_delivery_tag_seq,
        )
        .await?;

        let frame_opt = tokio::select! {
            res = read_frame_or_eof(&mut stream, negotiated_max_frame) => res?,
            () = &mut notified => {
                pump_deliveries(
                    &mut stream,
                    &broker,
                    &mut sessions,
                    &mut next_delivery_tag_seq,
                )
                .await?;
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
                write_frame(&mut stream, &Frame::amqp(0, reply.encode())).await?;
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
                write_frame(&mut stream, &Frame::amqp(channel, reply.encode())).await?;
            }
            Performative::Attach(attach) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_attach(&mut stream, &broker, session, attach).await?;
                }
            }
            Performative::Flow(flow) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_flow(&mut stream, session, flow).await?;
                }
            }
            Performative::Transfer(tx) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_transfer(&mut stream, &broker, session, tx).await?;
                }
            }
            Performative::Disposition(disp) => {
                if let Some(session) = sessions.get_mut(&frame.channel) {
                    handle_disposition(&mut stream, &broker, session, disp).await?;
                }
            }
            Performative::Detach(detach) => {
                if let Some(session) = sessions.get_mut(&frame.channel)
                    && let Some(link) = session.links_by_remote.remove(&detach.handle)
                {
                    let reply = Performative::Detach(Detach {
                        handle: link.local_handle,
                        closed: detach.closed,
                        error: None,
                    });
                    write_frame(
                        &mut stream,
                        &Frame::amqp(session.local_channel, reply.encode()),
                    )
                    .await?;
                }
            }
            Performative::End { .. } => {
                sessions.remove(&frame.channel);
                let reply = Performative::End { error: None };
                write_frame(&mut stream, &Frame::amqp(frame.channel, reply.encode())).await?;
            }
            Performative::Close { .. } => {
                let reply = Performative::Close { error: None };
                let _ = write_frame(&mut stream, &Frame::amqp(0, reply.encode())).await;
                return Ok(());
            }
        }
    }
}

async fn handle_attach<S: AsyncWrite + Unpin>(
    stream: &mut S,
    broker: &BrokerState,
    session: &mut SessionState,
    client_attach: Attach,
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

    let parsed = EntityTarget::parse_amqp_address(address);
    let kind_res: Result<LinkKind, ServiceBusError> = match parsed {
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
                        Ok(LinkKind::QueueOutbound {
                            queue: name,
                            sub_queue,
                            mode,
                        })
                    }
                },
                Ok(false) => Err(ServiceBusError::EntityNotFound(name.to_string())),
                Err(err) => Err(err),
            }
        }
        Ok(EntityTarget::Management {
            entity: Some(name),
            sub_queue,
        }) => match broker.store.queue_exists(name.clone()).await {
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
        },
        Ok(EntityTarget::Management { entity: None, .. } | EntityTarget::Subscription { .. }) => {
            Err(ServiceBusError::EntityNotFound(address.to_owned()))
        }
        Err(err) => Err(err),
    };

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
                initial_delivery_count: if server_role == Role::Sender {
                    Some(0)
                } else {
                    None
                },
                max_message_size: Some(262_144),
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
                initial_delivery_count: if server_role == Role::Sender {
                    Some(0)
                } else {
                    None
                },
                max_message_size: None,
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
    stream: &mut S,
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

async fn handle_transfer<S: AsyncWrite + Unpin>(
    stream: &mut S,
    broker: &BrokerState,
    session: &mut SessionState,
    tx: Transfer,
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

    let outcome = match link_kind {
        LinkKind::CbsInbound => {
            let msg = AmqpMessage::decode(&completed.payload)?;
            let req = CbsRequest::from_message(&msg)?;
            let resp_bytes = req.response(200, "OK").encode();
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
            let domain_msgs = messages.iter().map(amqp_to_new_message).collect();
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
        LinkKind::CbsOutbound { .. }
        | LinkKind::ManagementOutbound { .. }
        | LinkKind::QueueOutbound { .. } => DeliveryState::Rejected {
            error: Some(ErrorCondition::new(
                "amqp:not-allowed",
                "transfer received on outbound link",
            )),
        },
    };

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
    stream: &mut S,
    broker: &BrokerState,
    session: &mut SessionState,
    disp: Disposition,
) -> Result<(), AmqpError> {
    let last = disp.last.unwrap_or(disp.first);
    let mut delivery_id = disp.first;
    let mut settlement_error: Option<ServiceBusError> = None;
    loop {
        if let Some(entry) = session.unsettled.remove(&delivery_id) {
            let outcome = match &disp.state {
                Some(DeliveryState::Accepted) => {
                    broker
                        .store
                        .complete(entry.queue, entry.sub_queue, entry.lock_token)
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
                    let reason = error
                        .as_ref()
                        .and_then(|e| {
                            e.info
                                .iter()
                                .find(|(k, _)| k.as_str() == Some("DeadLetterReason"))
                                .and_then(|(_, v)| v.as_str())
                        })
                        .unwrap_or("DeadLettered")
                        .to_owned();
                    let description = error
                        .as_ref()
                        .and_then(|e| {
                            e.info
                                .iter()
                                .find(|(k, _)| k.as_str() == Some("DeadLetterErrorDescription"))
                                .and_then(|(_, v)| v.as_str())
                                .or(e.description.as_deref())
                        })
                        .unwrap_or("")
                        .to_owned();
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
                None => Ok(()),
            };
            if let Err(err) = outcome
                && settlement_error.is_none()
            {
                settlement_error = Some(err);
            }
        }
        if delivery_id >= last {
            break;
        }
        delivery_id = delivery_id.saturating_add(1);
    }

    if !disp.settled {
        let reply_state = match settlement_error {
            None => DeliveryState::Accepted,
            Some(err) => DeliveryState::Rejected {
                error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
            },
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

async fn pump_deliveries<S: AsyncWrite + Unpin>(
    stream: &mut S,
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
                    } = &link.kind
                    {
                        Some((
                            link.local_handle,
                            queue.clone(),
                            *sub_queue,
                            *mode,
                            (link.credit as usize).min(32),
                        ))
                    } else {
                        None
                    }
                });

            if let Some((local_handle, queue, sub_queue, mode, limit)) = queue_pull
                && let Ok(messages) = broker
                    .store
                    .receive(queue.clone(), sub_queue, mode, limit)
                    .await
            {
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
                        payload,
                    });
                    write_frame(stream, &Frame::amqp(session.local_channel, tx.encode())).await?;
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

async fn read_protocol_header<S: AsyncRead + Unpin>(
    stream: &mut S,
) -> Result<ProtocolHeader, AmqpError> {
    let mut buf = [0u8; 8];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|_| AmqpError::Truncated)?;
    ProtocolHeader::parse(buf)
}

async fn read_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    max_frame_size: u32,
) -> Result<Frame, AmqpError> {
    read_frame_or_eof(stream, max_frame_size)
        .await?
        .ok_or(AmqpError::Truncated)
}

async fn read_frame_or_eof<S: AsyncRead + Unpin>(
    stream: &mut S,
    max_frame_size: u32,
) -> Result<Option<Frame>, AmqpError> {
    let mut header = [0u8; 8];
    let first = stream
        .read(&mut header[..1])
        .await
        .map_err(|_| AmqpError::Truncated)?;
    if first == 0 {
        return Ok(None);
    }
    stream
        .read_exact(&mut header[1..])
        .await
        .map_err(|_| AmqpError::Truncated)?;
    let total_size = Frame::validate_header_size(header, max_frame_size)?;
    let mut payload = vec![0u8; total_size - 8];
    if !payload.is_empty() {
        stream
            .read_exact(&mut payload)
            .await
            .map_err(|_| AmqpError::Truncated)?;
    }
    Frame::decode_parts(header, &payload, max_frame_size).map(Some)
}

async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    frame: &Frame,
) -> Result<(), AmqpError> {
    let wire = frame.encode()?;
    write_all(stream, &wire).await
}

async fn write_all<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> Result<(), AmqpError> {
    stream
        .write_all(bytes)
        .await
        .map_err(|_| AmqpError::Truncated)?;
    stream.flush().await.map_err(|_| AmqpError::Truncated)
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

async fn handle_management_request(
    broker: &BrokerState,
    queue: &EntityName,
    sub_queue: SubQueue,
    req: &AmqpMessage,
) -> AmqpMessage {
    let correlation_id = req.properties.as_ref().and_then(|p| p.message_id.clone());
    let operation = req
        .application_properties
        .iter()
        .find(|(k, _)| k == "operation")
        .and_then(|(_, v)| v.as_str())
        .unwrap_or_default();

    if operation != "com.microsoft:update-disposition" {
        return management_response(
            correlation_id,
            501,
            &format!("unsupported management operation `{operation}`"),
            Some("amqp:not-implemented"),
        );
    }

    let entries = match &req.body {
        MessageBody::Value(Value::Map(m)) => m.as_slice(),
        _ => {
            return management_response(
                correlation_id,
                400,
                "update-disposition body must be an AMQP map",
                Some("amqp:invalid-field"),
            );
        }
    };

    let status = entries
        .iter()
        .find(|(k, _)| k.as_str() == Some("disposition-status"))
        .and_then(|(_, v)| v.as_str())
        .unwrap_or_default();
    let dlq_reason = entries
        .iter()
        .find(|(k, _)| k.as_str() == Some("deadletter-reason"))
        .and_then(|(_, v)| v.as_str())
        .unwrap_or("DeadLettered")
        .to_owned();
    let dlq_desc = entries
        .iter()
        .find(|(k, _)| k.as_str() == Some("deadletter-description"))
        .and_then(|(_, v)| v.as_str())
        .unwrap_or("")
        .to_owned();

    let tokens: Vec<LockToken> = entries
        .iter()
        .find(|(k, _)| k.as_str() == Some("lock-tokens"))
        .and_then(|(_, v)| v.as_list())
        .map(|items| {
            items
                .iter()
                .filter_map(|v| match v {
                    Value::Uuid(bytes) => Some(LockToken(*bytes)),
                    Value::Binary(b) if b.len() == 16 => {
                        let mut arr = [0u8; 16];
                        arr.copy_from_slice(b);
                        Some(LockToken(arr))
                    }
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();

    for token in tokens {
        let swapped = swap_dotnet_guid(token);
        let result = match status {
            "completed" => match broker.store.complete(queue.clone(), sub_queue, token).await {
                Err(ServiceBusError::MessageLockLost(_)) => {
                    broker
                        .store
                        .complete(queue.clone(), sub_queue, swapped)
                        .await
                }
                other => other,
            },
            "abandoned" => match broker.store.abandon(queue.clone(), sub_queue, token).await {
                Err(ServiceBusError::MessageLockLost(_)) => {
                    broker
                        .store
                        .abandon(queue.clone(), sub_queue, swapped)
                        .await
                }
                other => other,
            },
            "suspended" => {
                match broker
                    .store
                    .dead_letter(
                        queue.clone(),
                        sub_queue,
                        token,
                        dlq_reason.clone(),
                        dlq_desc.clone(),
                    )
                    .await
                {
                    Err(ServiceBusError::MessageLockLost(_)) => {
                        broker
                            .store
                            .dead_letter(
                                queue.clone(),
                                sub_queue,
                                swapped,
                                dlq_reason.clone(),
                                dlq_desc.clone(),
                            )
                            .await
                    }
                    other => other,
                }
            }
            other => {
                return management_response(
                    correlation_id,
                    400,
                    &format!("unsupported disposition-status `{other}`"),
                    Some("amqp:invalid-field"),
                );
            }
        };
        if let Err(err) = result {
            let code = match err {
                ServiceBusError::MessageLockLost(_) => 410,
                ServiceBusError::EntityNotFound(_) => 404,
                _ => 500,
            };
            return management_response(
                correlation_id,
                code,
                &err.to_string(),
                Some(err.amqp_condition()),
            );
        }
    }

    broker.notify_waiters();
    management_response(correlation_id, 200, "OK", None)
}

fn management_response(
    correlation_id: Option<Value>,
    status_code: i32,
    description: &str,
    error_condition: Option<&str>,
) -> AmqpMessage {
    let mut app_props = vec![
        ("statusCode".to_owned(), Value::Int(status_code)),
        (
            "statusDescription".to_owned(),
            Value::String(description.to_owned()),
        ),
        ("status-code".to_owned(), Value::Int(status_code)),
        (
            "status-description".to_owned(),
            Value::String(description.to_owned()),
        ),
    ];
    if let Some(cond) = error_condition {
        app_props.push(("errorCondition".to_owned(), Value::Symbol(cond.to_owned())));
    }
    AmqpMessage {
        header: None,
        message_annotations: Vec::new(),
        properties: Some(MessageProperties {
            correlation_id,
            ..MessageProperties::default()
        }),
        application_properties: app_props,
        body: MessageBody::Empty,
    }
}

/// Converts between RFC 4122 big-endian UUID bytes and .NET `Guid` mixed-endian bytes.
const fn swap_dotnet_guid(token: LockToken) -> LockToken {
    let b = token.0;
    LockToken([
        b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6], b[8], b[9], b[10], b[11], b[12], b[13],
        b[14], b[15],
    ])
}
