//! AMQP 1.0 message transfer, settlement, and credit-driven delivery handlers.

use crate::amqp_conn::{
    BrokerState, ConnIo, INITIAL_RECEIVER_CREDIT, LinkKind, LinkState, Outgoing, PendingTransfer,
    SESSION_WINDOW, SessionState, UnsettledDelivery, write_frame,
};
use crate::amqp_convert::{amqp_to_new_message, broker_to_amqp_message};
use crate::auth::GrantedAccess;
use crate::management::handle_management_request;
use crate::store_bodies::{MAX_BATCH_BYTES, MAX_INLINE_BODY};
use crate::store_tx::StagedTxOp;
use crate::wire::{EntityName, ServiceBusError};
use azbus_amqp::{
    AmqpError, AmqpMessage, CbsRequest, DeliveryState, Detach, Disposition, ErrorCondition, Frame,
    MessageBody, Performative, Role, TransactionCommand, Transfer, Value,
};
use azuniverse_runtime::exec;
use std::collections::BTreeMap;
use std::pin::Pin;
use tokio::io::AsyncWrite;
use tracing::warn;

/// Enough to keep small messages fast. A large one lets others go in between.
const FRAMES_PER_TURN: usize = 32;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_transfer<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    tx: Transfer,
    transactions: &mut BTreeMap<Vec<u8>, Vec<StagedTxOp>>,
    next_txn_seq: &mut u64,
    conn_granted: &mut GrantedAccess,
    storing: &mut Option<Storing>,
) -> Result<(), AmqpError> {
    session.next_incoming_id = session.next_incoming_id.wrapping_add(1);
    session.unannounced_frames += 1;
    if session.unannounced_frames >= SESSION_WINDOW / 2 {
        // Large messages use up the window long before they use up the link's credit.
        let flow = Performative::Flow(session.flow(None));
        write_frame(stream, &Frame::amqp(session.local_channel, flow.encode())).await?;
    }

    let Some(link) = session.links_by_remote.get_mut(&tx.handle) else {
        return Ok(());
    };
    let local_handle = link.local_handle;

    if tx.aborted {
        // The sender cancelled the message. It counts as settled, so there is no outcome to send.
        link.pending = None;
        let replenish_flow = use_credit(link);
        return send_replenish_flow(stream, session, local_handle, replenish_flow).await;
    }

    // Reassemble multi-frame transfers (`more = true`). Frames of messages on different
    // links may alternate, so each link keeps its own.
    let mut completed = link.pending.take().unwrap_or_else(|| PendingTransfer {
        delivery_id: tx
            .delivery_id
            .unwrap_or_else(|| session.next_incoming_id.wrapping_sub(1)),
        message_format: tx.message_format,
        settled: tx.settled,
        state: tx.state,
        size: 0,
        payload: Vec::new(),
    });
    if tx.delivery_id.is_some_and(|id| id != completed.delivery_id) {
        return Err(AmqpError::InvalidPerformative(
            "a new delivery began before the previous one on its link ended".to_owned(),
        ));
    }
    completed.size += tx.payload.len();
    if completed.size > broker.max_message_size {
        // Skip the rest, but wait for the end of the message before answering.
        completed.payload = Vec::new();
    } else {
        completed.payload.extend_from_slice(&tx.payload);
    }
    if tx.more {
        link.pending = Some(completed);
        return Ok(());
    }
    let replenish_flow = use_credit(link);
    let link_kind = link.kind.clone();
    let to_topic = matches!(link_kind, LinkKind::TopicInbound { .. });

    if completed.size > broker.max_message_size {
        // The condition and text that Azure Service Bus uses, which the SDKs recognize.
        let error = ErrorCondition::new(
            "amqp:link:message-size-exceeded",
            format!(
                "The received message (delivery-id:{}, size:{} bytes) exceeds the limit \
                 ({} bytes) currently allowed on the link.",
                completed.delivery_id, completed.size, broker.max_message_size
            ),
        );
        if completed.settled {
            // Nobody waits for an outcome, so closing the link is the only way to tell.
            session.links_by_remote.remove(&tx.handle);
            let detach = Performative::Detach(Detach {
                handle: local_handle,
                closed: true,
                error: Some(error),
            });
            return write_frame(stream, &Frame::amqp(session.local_channel, detach.encode())).await;
        }
        let outcome = DeliveryState::Rejected { error: Some(error) };
        return send_transfer_reply(
            stream,
            session,
            &completed,
            outcome,
            local_handle,
            replenish_flow,
        )
        .await;
    }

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
                    match auth
                        .authenticate_cbs(req.token_type.as_deref().unwrap_or(""), &token_str)
                        .await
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
        LinkKind::QueueInbound { queue: entity } | LinkKind::TopicInbound { topic: entity } => {
            if let Some(rejected) = check_amqp_send_fault(broker, entity.as_str()).await? {
                rejected
            } else {
                let messages = AmqpMessage::decode_transfer_payload(
                    completed.message_format,
                    std::mem::take(&mut completed.payload),
                )?;
                let messages: Vec<_> = messages.into_iter().map(amqp_to_new_message).collect();
                let store = broker.store.clone();
                if let Some(txn_id) = tx_id {
                    match transactions.get_mut(&txn_id) {
                        Some(staged) => {
                            let queue = entity;
                            staged.push(match to_topic {
                                true => StagedTxOp::PublishTopic {
                                    topic: queue,
                                    messages,
                                },
                                false => StagedTxOp::EnqueueQueue { queue, messages },
                            });
                            DeliveryState::Transactional {
                                txn_id,
                                outcome: Some(Box::new(DeliveryState::Accepted)),
                            }
                        }
                        None => DeliveryState::Rejected {
                            error: Some(ErrorCondition::new(
                                "amqp:transaction:unknown-id",
                                "unknown transaction id",
                            )),
                        },
                    }
                } else {
                    let target = entity.clone();
                    let send = async move {
                        match to_topic {
                            true => store.publish_to_topic(target, messages).await,
                            false => store.enqueue(target, messages).await,
                        }
                        .map(drop)
                    };
                    if completed.size > MAX_INLINE_BODY {
                        // Takes a while. The rest of the connection goes on in the meantime.
                        let task = exec::spawn(send);
                        *storing = Some(Storing {
                            channel: session.local_channel,
                            remote_handle: tx.handle,
                            local_handle,
                            replenish_flow,
                            completed,
                            entity,
                            task: Box::pin(async move {
                                let failed = |_| ServiceBusError::Storage("send failed".into());
                                task.await.map_err(failed).flatten()
                            }),
                        });
                        return Ok(());
                    }
                    send_outcome(broker, &entity, send.await)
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

fn send_outcome(
    broker: &BrokerState,
    entity: &EntityName,
    result: Result<(), ServiceBusError>,
) -> DeliveryState {
    match result {
        Ok(()) => {
            broker.notify_enqueued(entity);
            DeliveryState::Accepted
        }
        Err(err) => DeliveryState::Rejected {
            error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
        },
    }
}

/// A large message on its way into the store. A connection stores one at a time.
pub(crate) struct Storing {
    channel: u16,
    remote_handle: u32,
    local_handle: u32,
    replenish_flow: Option<(u32, u32)>,
    completed: PendingTransfer,
    entity: EntityName,
    /// Goes on even if the connection ends.
    task: Pin<Box<dyn Future<Output = Result<(), ServiceBusError>> + Send>>,
}

impl Storing {
    /// Waits for the current one, or for good if there is none. Safe to cancel.
    pub(crate) async fn result(current: &mut Option<Self>) -> Result<(), ServiceBusError> {
        match current {
            Some(storing) => storing.task.as_mut().await,
            None => std::future::pending().await,
        }
    }

    /// Whether `next` has to wait: messages of one link are stored in order, and answered
    /// before their link ends.
    pub(crate) fn must_finish_before(
        &self,
        channel: u16,
        next: &Performative,
        session: Option<&SessionState>,
    ) -> bool {
        let same_link = |handle| channel == self.channel && handle == self.remote_handle;
        match next {
            Performative::Transfer(tx) => {
                let earlier = session
                    .and_then(|session| session.links_by_remote.get(&tx.handle)?.pending.as_ref())
                    .map_or(0, |pending| pending.size);
                let large = earlier + tx.payload.len() > MAX_INLINE_BODY;
                same_link(tx.handle) || (large && !tx.more)
            }
            Performative::Detach(detach) => same_link(detach.handle),
            Performative::End { .. } => channel == self.channel,
            Performative::Close { .. } => true,
            _ => false,
        }
    }

    pub(crate) async fn finish<S: AsyncWrite + Unpin>(
        self,
        stream: &mut ConnIo<S>,
        broker: &BrokerState,
        sessions: &mut BTreeMap<u16, SessionState>,
        result: Result<(), ServiceBusError>,
    ) -> Result<(), AmqpError> {
        let outcome = send_outcome(broker, &self.entity, result);
        let Some(session) = sessions.get_mut(&self.channel) else {
            return Ok(());
        };
        send_transfer_reply(
            stream,
            session,
            &self.completed,
            outcome,
            self.local_handle,
            self.replenish_flow,
        )
        .await
    }
}

async fn check_amqp_send_fault(
    broker: &BrokerState,
    entity_path: &str,
) -> Result<Option<DeliveryState>, AmqpError> {
    let Some(faults) = &broker.faults else {
        return Ok(None);
    };
    match crate::faults::maybe_inject_amqp_fault(faults, "SEND", entity_path).await {
        crate::faults::AmqpFaultOutcome::Continue => Ok(None),
        crate::faults::AmqpFaultOutcome::ResetConnection => Err(AmqpError::Truncated),
        crate::faults::AmqpFaultOutcome::Reject {
            condition,
            description,
        } => Ok(Some(DeliveryState::Rejected {
            error: Some(ErrorCondition::new(condition, description)),
        })),
    }
}

async fn send_transfer_reply<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &mut SessionState,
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

    send_replenish_flow(stream, session, local_handle, replenish_flow).await
}

/// Counts one finished delivery. Returns the new delivery count and credit when the sender
/// is running out.
fn use_credit(link: &mut LinkState) -> Option<(u32, u32)> {
    link.delivery_count = link.delivery_count.wrapping_add(1);
    link.credit = link.credit.saturating_sub(1);
    if link.credit >= 250 {
        return None;
    }
    link.credit = INITIAL_RECEIVER_CREDIT;
    Some((link.delivery_count, link.credit))
}

async fn send_replenish_flow<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &mut SessionState,
    local_handle: u32,
    replenish_flow: Option<(u32, u32)>,
) -> Result<(), AmqpError> {
    let Some((delivery_count, credit)) = replenish_flow else {
        return Ok(());
    };
    let flow = session.flow(Some((local_handle, delivery_count, credit)));
    let flow = Performative::Flow(flow);
    write_frame(stream, &Frame::amqp(session.local_channel, flow.encode())).await
}

pub(crate) async fn handle_disposition<S: AsyncWrite + Unpin>(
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
                        let entity = entry.queue.clone();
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
                            broker.notify_dead_lettered(&entity);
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

/// Sends up to [`FRAMES_PER_TURN`] frames of what waits on one link while the client's window
/// allows, each delivery in as many frames as the client's maximum frame size requires.
async fn send_outgoing<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &mut SessionState,
    remote_handle: u32,
) -> Result<(), AmqpError> {
    let Some(link) = session.links_by_remote.get_mut(&remote_handle) else {
        return Ok(());
    };
    let mut frames = 0;
    while let Some(next) = link.outgoing.front_mut() {
        let (performative, finished) = match next {
            Outgoing::Flow(flow) => {
                // It waited behind deliveries.
                flow.next_outgoing_id = session.next_outgoing_id;
                flow.next_incoming_id = Some(session.next_incoming_id);
                (Performative::Flow(flow.clone()), true)
            }
            Outgoing::Delivery { .. }
                if session.client_window == 0 || frames == FRAMES_PER_TURN =>
            {
                return Ok(());
            }
            Outgoing::Delivery {
                transfer,
                sent,
                lock,
            } => {
                if *sent == 0 {
                    // Clients expect the ids of a session in order, so number them only now.
                    let id = session.next_delivery_id;
                    session.next_delivery_id = id.wrapping_add(1);
                    transfer.delivery_id = Some(id);
                    if let Some(lock) = lock.take() {
                        session.unsettled.insert(id, lock);
                    }
                } else {
                    // Only the first frame has to name the delivery's tag.
                    transfer.delivery_tag = None;
                }
                let mut part = Transfer {
                    payload: Vec::new(),
                    delivery_tag: transfer.delivery_tag.clone(),
                    state: transfer.state.clone(),
                    ..*transfer
                };
                let header = 8 + Performative::Transfer(part.clone()).encode().len();
                let room = (stream.peer_max_frame_size as usize)
                    .saturating_sub(header)
                    .max(1);
                let end = transfer.payload.len().min(*sent + room);
                part.payload = transfer.payload[*sent..end].to_vec();
                part.more = end < transfer.payload.len();
                *sent = end;
                session.client_window -= 1;
                session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
                frames += 1;
                let finished = !part.more;
                (Performative::Transfer(part), finished)
            }
        };
        if finished {
            link.outgoing.pop_front();
        }
        let frame = Frame::amqp(session.local_channel, performative.encode());
        write_frame(stream, &frame).await?;
    }
    Ok(())
}

/// Sends ready deliveries, a turn for each link. Returns whether more could be sent at once, so
/// that the connection can read in between.
pub(crate) async fn pump_deliveries<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    sessions: &mut BTreeMap<u16, SessionState>,
    next_tag: &mut u64,
) -> Result<bool, AmqpError> {
    let mut any_more = false;
    for session in sessions.values_mut() {
        let mut more = false;
        let mut remote_handles: Vec<u32> = session.links_by_remote.keys().copied().collect();
        let next = remote_handles.partition_point(|handle| *handle <= session.last_served);
        remote_handles.rotate_left(next);
        for remote_handle in remote_handles {
            // A link that can't send yet keeps its turn.
            if session.client_window == 0 {
                break;
            }
            session.last_served = remote_handle;
            let window_bytes = (session.client_window as usize)
                .saturating_mul(stream.peer_max_frame_size as usize);
            if let Some(link) = session.links_by_remote.get_mut(&remote_handle)
                && link.outgoing.is_empty()
            {
                let count = link.credit.min(32).min(session.client_window) as usize;
                take_messages(broker, link, next_tag, count, window_bytes).await;
                // There may be more than one batch. Nothing else would ask for the next one.
                more |= !link.outgoing.is_empty() && link.credit > 0;
            }
            send_outgoing(stream, session, remote_handle).await?;
        }
        let waiting = |link: &LinkState| !link.outgoing.is_empty();
        more |= session.links_by_remote.values().any(waiting);
        any_more |= more && session.client_window > 0;
    }
    Ok(any_more)
}

/// Queues what is ready for one link: `$cbs` and `$management` replies, or up to `count`
/// messages of its queue. Even large ones should fit in the client's window of `window_bytes`,
/// so that messages aren't locked or deleted long before the client can get them.
async fn take_messages(
    broker: &BrokerState,
    link: &mut LinkState,
    next_tag: &mut u64,
    count: usize,
    window_bytes: usize,
) {
    if count == 0 {
        return;
    }
    let handle = link.local_handle;
    let mut tag = || {
        let tag = next_tag.to_be_bytes().to_vec();
        *next_tag = next_tag.wrapping_add(1);
        tag
    };
    let delivery = |delivery_tag, payload, lock: Option<UnsettledDelivery>| Outgoing::Delivery {
        transfer: Transfer {
            handle,
            delivery_id: None,
            delivery_tag: Some(delivery_tag),
            message_format: 0,
            settled: lock.is_none(),
            more: false,
            state: None,
            aborted: false,
            payload,
        },
        sent: 0,
        lock,
    };
    let taken: Vec<Outgoing> = match &mut link.kind {
        LinkKind::CbsOutbound { queued, .. } | LinkKind::ManagementOutbound { queued, .. } => {
            let replies = queued.drain(..queued.len().min(count));
            replies.map(|reply| delivery(tag(), reply, None)).collect()
        }
        LinkKind::QueueOutbound {
            queue,
            sub_queue,
            mode,
            session_id,
            session_owner,
        } => {
            let (store, bytes) = (&broker.store, window_bytes.min(MAX_BATCH_BYTES));
            let (entity, sub_queue, mode) = (queue.clone(), *sub_queue, *mode);
            let received = match session_id.clone().zip(session_owner.clone()) {
                Some((id, owner)) => {
                    store
                        .receive_for_session_owner(entity, sub_queue, id, owner, mode, count, bytes)
                        .await
                }
                None => {
                    store
                        .receive_up_to(entity, sub_queue, mode, count, bytes)
                        .await
                }
            };
            let received = received.unwrap_or_else(|error| {
                // A deleted queue has nothing to deliver. Anything else is a fault.
                if !matches!(error, ServiceBusError::EntityNotFound(_)) {
                    warn!(%error, entity = queue.as_str(), "could not take messages from the store");
                }
                Vec::new()
            });
            received
                .into_iter()
                .map(|message| {
                    let lock = message.lock_token.map(|lock_token| UnsettledDelivery {
                        queue: queue.clone(),
                        sub_queue,
                        lock_token,
                    });
                    let tag = message
                        .lock_token
                        .map_or_else(&mut tag, |token| token.as_bytes().to_vec());
                    delivery(tag, broker_to_amqp_message(message).into_encoded(), lock)
                })
                .collect()
        }
        _ => return,
    };
    let taken_count = u32::try_from(taken.len()).unwrap_or(u32::MAX);
    link.credit = link.credit.saturating_sub(taken_count);
    link.delivery_count = link.delivery_count.wrapping_add(taken_count);
    link.outgoing.extend(taken);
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
