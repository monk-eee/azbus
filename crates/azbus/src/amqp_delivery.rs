//! AMQP 1.0 message transfer, settlement, and credit-driven delivery handlers.

use crate::amqp_conn::{
    BrokerState, ConnIo, INITIAL_RECEIVER_CREDIT, LinkKind, LinkState, MAX_MESSAGE_SIZE, Outgoing,
    PendingTransfer, SESSION_WINDOW, SessionState, UnsettledDelivery, write_frame,
};
use crate::amqp_convert::{amqp_to_new_message, broker_to_amqp_message};
use crate::auth::GrantedAccess;
use crate::management::handle_management_request;
use crate::store_tx::StagedTxOp;
use crate::wire::{ReceiveMode, ServiceBusError};
use azbus_amqp::{
    AmqpError, AmqpMessage, CbsRequest, DeliveryState, Detach, Disposition, ErrorCondition, Frame,
    MessageBody, Performative, Role, TransactionCommand, Transfer, Value,
};
use std::collections::BTreeMap;
use tokio::io::AsyncWrite;

#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_transfer<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    session: &mut SessionState,
    tx: Transfer,
    transactions: &mut BTreeMap<Vec<u8>, Vec<StagedTxOp>>,
    next_txn_seq: &mut u64,
    conn_granted: &mut GrantedAccess,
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
    if completed.size > MAX_MESSAGE_SIZE {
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

    if completed.size > MAX_MESSAGE_SIZE {
        // The condition and text that Azure Service Bus uses, which the SDKs recognize.
        let error = ErrorCondition::new(
            "amqp:link:message-size-exceeded",
            format!(
                "The received message (delivery-id:{}, size:{} bytes) exceeds the limit \
                 ({MAX_MESSAGE_SIZE} bytes) currently allowed on the link.",
                completed.delivery_id, completed.size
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
        LinkKind::QueueInbound { queue } => {
            if let Some(rejected) = check_amqp_send_fault(broker, queue.as_str()).await? {
                rejected
            } else {
                let messages = AmqpMessage::decode_transfer_payload(
                    completed.message_format,
                    &completed.payload,
                )?;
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
                    match broker.store.enqueue(queue.clone(), domain_msgs).await {
                        Ok(_) => {
                            broker.notify_enqueued(&queue);
                            DeliveryState::Accepted
                        }
                        Err(err) => DeliveryState::Rejected {
                            error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
                        },
                    }
                }
            }
        }
        LinkKind::TopicInbound { topic } => {
            if let Some(rejected) = check_amqp_send_fault(broker, topic.as_str()).await? {
                rejected
            } else {
                let messages = AmqpMessage::decode_transfer_payload(
                    completed.message_format,
                    &completed.payload,
                )?;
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
                    match broker
                        .store
                        .publish_to_topic(topic.clone(), domain_msgs)
                        .await
                    {
                        Ok(_) => {
                            broker.notify_enqueued(&topic);
                            DeliveryState::Accepted
                        }
                        Err(err) => DeliveryState::Rejected {
                            error: Some(ErrorCondition::new(err.amqp_condition(), err.to_string())),
                        },
                    }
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

/// Sends what waits while the client's window allows, each delivery in as many frames as the
/// client's maximum frame size requires. The rest stays until the client's next flow.
async fn send_outgoing<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    session: &mut SessionState,
) -> Result<(), AmqpError> {
    while let Some(next) = session.outgoing.front_mut() {
        let (performative, finished) = match next {
            Outgoing::Flow(flow) => {
                // It may have waited behind deliveries.
                flow.next_outgoing_id = session.next_outgoing_id;
                flow.next_incoming_id = Some(session.next_incoming_id);
                (Performative::Flow(flow.clone()), true)
            }
            Outgoing::Delivery(..) if session.client_window == 0 => return Ok(()),
            Outgoing::Delivery(delivery, sent) => {
                let mut part = Transfer {
                    payload: Vec::new(),
                    delivery_tag: delivery.delivery_tag.clone(),
                    state: delivery.state.clone(),
                    ..*delivery
                };
                if *sent > 0 {
                    // Only the first frame has to name the delivery's tag.
                    part.delivery_tag = None;
                }
                let header = 8 + Performative::Transfer(part.clone()).encode().len();
                let room = (stream.peer_max_frame_size as usize)
                    .saturating_sub(header)
                    .max(1);
                let end = delivery.payload.len().min(*sent + room);
                part.payload = delivery.payload[*sent..end].to_vec();
                part.more = end < delivery.payload.len();
                *sent = end;
                session.client_window -= 1;
                session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
                let finished = !part.more;
                (Performative::Transfer(part), finished)
            }
        };
        if finished {
            session.outgoing.pop_front();
        }
        let frame = Frame::amqp(session.local_channel, performative.encode());
        write_frame(stream, &frame).await?;
    }
    Ok(())
}

/// How many messages to take from the store. Even large ones should fit in the client's
/// window, so that messages aren't locked or deleted long before the client can get them.
fn receive_limit(credit: u32, client_window: u32, peer_max_frame_size: u32) -> usize {
    let frames = (MAX_MESSAGE_SIZE as u32).div_ceil(peer_max_frame_size) + 1;
    match client_window {
        0 => 0,
        window => credit.min(32).min((window / frames).max(1)) as usize,
    }
}

pub(crate) async fn pump_deliveries<S: AsyncWrite + Unpin>(
    stream: &mut ConnIo<S>,
    broker: &BrokerState,
    sessions: &mut BTreeMap<u16, SessionState>,
    next_tag: &mut u64,
) -> Result<(), AmqpError> {
    for session in sessions.values_mut() {
        send_outgoing(stream, session).await?;
        let mut remote_handles: Vec<u32> = session.links_by_remote.keys().copied().collect();
        let next = remote_handles.partition_point(|handle| *handle <= session.last_served);
        remote_handles.rotate_left(next);
        for remote_handle in remote_handles {
            // A link that can't send yet keeps its turn.
            if !session.outgoing.is_empty() || session.client_window == 0 {
                break;
            }
            session.last_served = remote_handle;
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
                let delivery_id = session.next_delivery_id;
                session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
                let tag = next_tag.to_be_bytes().to_vec();
                *next_tag = next_tag.wrapping_add(1);
                let tx = Transfer {
                    handle: local_handle,
                    delivery_id: Some(delivery_id),
                    delivery_tag: Some(tag),
                    message_format: 0,
                    settled: true,
                    more: false,
                    state: None,
                    aborted: false,
                    payload,
                };
                session.outgoing.push_back(Outgoing::Delivery(tx, 0));
            }
            send_outgoing(stream, session).await?;

            // 2. Deliver ready queue messages for QueueOutbound links with credit > 0.
            let client_window = match session.outgoing.is_empty() {
                true => session.client_window,
                false => 0,
            };
            let peer_max_frame_size = stream.peer_max_frame_size;
            let queue_pull = session
                .links_by_remote
                .get(&remote_handle)
                .and_then(|link| {
                    let limit = receive_limit(link.credit, client_window, peer_max_frame_size);
                    if limit == 0 {
                        return None;
                    }
                    if let LinkKind::QueueOutbound {
                        queue,
                        sub_queue,
                        mode,
                        session_id,
                        ..
                    } = &link.kind
                    {
                        Some((
                            link.local_handle,
                            queue.clone(),
                            *sub_queue,
                            *mode,
                            session_id.clone(),
                            limit,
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
                        let delivery_id = session.next_delivery_id;
                        session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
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
                        let tx = Transfer {
                            handle: local_handle,
                            delivery_id: Some(delivery_id),
                            delivery_tag: Some(delivery_tag),
                            message_format: 0,
                            settled,
                            more: false,
                            state: None,
                            aborted: false,
                            payload,
                        };
                        session.outgoing.push_back(Outgoing::Delivery(tx, 0));
                    }
                    send_outgoing(stream, session).await?;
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
