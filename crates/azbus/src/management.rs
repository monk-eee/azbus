//! Azure Service Bus `<entity>/$management` AMQP 1.0 request/response handlers.
//!
//! Supports `v0.1.0` queue operations:
//! - `com.microsoft:update-disposition` (completed, abandoned, suspended/DLQ, defered/deferred)
//! - `com.microsoft:peek-message`
//! - `com.microsoft:renew-lock`
//! - `com.microsoft:receive-by-sequence-number`
//! - `com.microsoft:schedule-message`
//! - `com.microsoft:cancel-scheduled-message`

use crate::amqp_conn::BrokerState;
use crate::amqp_convert::{amqp_to_new_message, broker_to_amqp_message};
use crate::wire::{EntityName, LockToken, ReceiveMode, SequenceNumber, ServiceBusError, SubQueue};
use azbus_amqp::{AmqpMessage, MessageBody, MessageProperties, Value};

/// Dispatches an inbound `$management` AMQP request message and returns the correlated response.
pub async fn handle_management_request(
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

    let entries = match &req.body {
        MessageBody::Value(Value::Map(m)) => m.as_slice(),
        _ => {
            return error_response(
                correlation_id,
                400,
                "management request body must be an AMQP map",
                "amqp:invalid-field",
            );
        }
    };

    match operation {
        "com.microsoft:update-disposition" => {
            handle_update_disposition(broker, queue, sub_queue, correlation_id, entries).await
        }
        "com.microsoft:peek-message" => {
            handle_peek(broker, queue, sub_queue, correlation_id, entries).await
        }
        "com.microsoft:renew-lock" => {
            handle_renew_lock(broker, queue, sub_queue, correlation_id, entries).await
        }
        "com.microsoft:receive-by-sequence-number" => {
            handle_receive_by_seq(broker, queue, sub_queue, correlation_id, entries).await
        }
        "com.microsoft:schedule-message" => {
            handle_schedule(broker, queue, correlation_id, entries).await
        }
        "com.microsoft:cancel-scheduled-message" => {
            handle_cancel_scheduled(broker, queue, correlation_id, entries).await
        }
        other => error_response(
            correlation_id,
            501,
            &format!("unsupported management operation `{other}`"),
            "amqp:not-implemented",
        ),
    }
}

async fn handle_update_disposition(
    broker: &BrokerState,
    queue: &EntityName,
    sub_queue: SubQueue,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let status = map_str(entries, "disposition-status").unwrap_or_default();
    let dlq_reason = map_str(entries, "deadletter-reason")
        .unwrap_or("DeadLettered")
        .to_owned();
    let dlq_desc = map_str(entries, "deadletter-description")
        .unwrap_or("")
        .to_owned();
    let tokens = extract_lock_tokens(entries);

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
            "defered" | "deferred" => {
                match broker.store.defer(queue.clone(), sub_queue, token).await {
                    Err(ServiceBusError::MessageLockLost(_)) => {
                        broker.store.defer(queue.clone(), sub_queue, swapped).await
                    }
                    other => other,
                }
            }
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
                return error_response(
                    correlation_id,
                    400,
                    &format!("unsupported disposition-status `{other}`"),
                    "amqp:invalid-field",
                );
            }
        };
        if let Err(err) = result {
            return domain_error_response(correlation_id, &err);
        }
    }

    broker.notify_waiters();
    ok_response(correlation_id, 200, "OK", MessageBody::Empty)
}

async fn handle_peek(
    broker: &BrokerState,
    queue: &EntityName,
    sub_queue: SubQueue,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let from_seq = map_value(entries, "from-sequence-number")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let count = map_value(entries, "message-count")
        .and_then(Value::as_i64)
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(1)
        .min(256);

    match broker
        .store
        .peek(queue.clone(), sub_queue, SequenceNumber(from_seq), count)
        .await
    {
        Ok(messages) if messages.is_empty() => {
            ok_response(correlation_id, 204, "NoContent", MessageBody::Empty)
        }
        Ok(messages) => {
            let encoded: Vec<Value> = messages
                .iter()
                .map(|m| {
                    Value::Map(vec![(
                        Value::String("message".to_owned()),
                        Value::Binary(broker_to_amqp_message(m).encode()),
                    )])
                })
                .collect();
            let body = MessageBody::Value(Value::Map(vec![(
                Value::String("messages".to_owned()),
                Value::List(encoded),
            )]));
            ok_response(correlation_id, 200, "OK", body)
        }
        Err(err) => domain_error_response(correlation_id, &err),
    }
}

async fn handle_renew_lock(
    broker: &BrokerState,
    queue: &EntityName,
    sub_queue: SubQueue,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let tokens = extract_lock_tokens(entries);
    let mut expirations = Vec::with_capacity(tokens.len());
    for token in tokens {
        let swapped = swap_dotnet_guid(token);
        let res = match broker
            .store
            .renew_lock(queue.clone(), sub_queue, token)
            .await
        {
            Err(ServiceBusError::MessageLockLost(_)) => {
                broker
                    .store
                    .renew_lock(queue.clone(), sub_queue, swapped)
                    .await
            }
            other => other,
        };
        match res {
            Ok(until_ms) => expirations.push(Value::Timestamp(until_ms)),
            Err(err) => return domain_error_response(correlation_id, &err),
        }
    }
    let body = MessageBody::Value(Value::Map(vec![(
        Value::String("expirations".to_owned()),
        Value::Array(expirations),
    )]));
    ok_response(correlation_id, 200, "OK", body)
}

async fn handle_receive_by_seq(
    broker: &BrokerState,
    queue: &EntityName,
    sub_queue: SubQueue,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let seqs = extract_sequence_numbers(entries);
    // AMQP receiver-settle-mode: 0 = First (ReceiveAndDelete), 1 = Second (PeekLock).
    let mode = match map_value(entries, "receiver-settle-mode").and_then(Value::as_u32) {
        Some(0) => ReceiveMode::ReceiveAndDelete,
        _ => ReceiveMode::PeekLock,
    };

    match broker
        .store
        .receive_by_sequence_number(queue.clone(), sub_queue, seqs, mode)
        .await
    {
        Ok(messages) => {
            let encoded: Vec<Value> = messages
                .iter()
                .map(|m| {
                    let mut entry = vec![(
                        Value::String("message".to_owned()),
                        Value::Binary(broker_to_amqp_message(m).encode()),
                    )];
                    if let Some(token) = m.lock_token {
                        entry.push((
                            Value::String("lock-token".to_owned()),
                            Value::Uuid(*token.as_bytes()),
                        ));
                    }
                    Value::Map(entry)
                })
                .collect();
            let body = MessageBody::Value(Value::Map(vec![(
                Value::String("messages".to_owned()),
                Value::List(encoded),
            )]));
            ok_response(correlation_id, 200, "OK", body)
        }
        Err(err) => domain_error_response(correlation_id, &err),
    }
}

async fn handle_schedule(
    broker: &BrokerState,
    queue: &EntityName,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let Some(raw_list) = map_value(entries, "messages").and_then(Value::as_list) else {
        return error_response(
            correlation_id,
            400,
            "schedule-message request missing `messages` list",
            "amqp:invalid-field",
        );
    };

    let mut to_enqueue = Vec::with_capacity(raw_list.len());
    for item in raw_list {
        let Some(fields) = item.as_map() else {
            return error_response(
                correlation_id,
                400,
                "each scheduled message entry must be an AMQP map",
                "amqp:invalid-field",
            );
        };
        let Some(wire_bytes) = map_value(fields, "message").and_then(Value::as_bytes) else {
            return error_response(
                correlation_id,
                400,
                "scheduled message entry missing binary `message` field",
                "amqp:invalid-field",
            );
        };
        let decoded = match AmqpMessage::decode(wire_bytes) {
            Ok(msg) => msg,
            Err(err) => {
                return error_response(
                    correlation_id,
                    400,
                    &format!("invalid scheduled AMQP message: {err}"),
                    "amqp:invalid-field",
                );
            }
        };
        let mut domain = amqp_to_new_message(&decoded);
        if domain.message_id.is_none() {
            domain.message_id = map_str(fields, "message-id").map(str::to_owned);
        }
        if domain.session_id.is_none() {
            domain.session_id = map_str(fields, "session-id").map(str::to_owned);
        }
        if domain.partition_key.is_none() {
            domain.partition_key = map_str(fields, "partition-key").map(str::to_owned);
        }
        to_enqueue.push(domain);
    }

    let enqueue_res = if broker
        .store
        .topic_exists(queue.clone())
        .await
        .unwrap_or(false)
    {
        broker
            .store
            .publish_to_topic(queue.clone(), to_enqueue)
            .await
    } else {
        broker.store.enqueue(queue.clone(), to_enqueue).await
    };
    match enqueue_res {
        Ok(seqs) => {
            broker.notify_waiters();
            let seq_values: Vec<Value> = seqs.into_iter().map(|s| Value::Long(s.0)).collect();
            let body = MessageBody::Value(Value::Map(vec![(
                Value::String("sequence-numbers".to_owned()),
                Value::Array(seq_values),
            )]));
            ok_response(correlation_id, 200, "OK", body)
        }
        Err(err) => domain_error_response(correlation_id, &err),
    }
}

async fn handle_cancel_scheduled(
    broker: &BrokerState,
    queue: &EntityName,
    correlation_id: Option<Value>,
    entries: &[(Value, Value)],
) -> AmqpMessage {
    let seqs = extract_sequence_numbers(entries);
    match broker.store.cancel_scheduled(queue.clone(), seqs).await {
        Ok(()) => ok_response(correlation_id, 200, "OK", MessageBody::Empty),
        Err(err) => domain_error_response(correlation_id, &err),
    }
}

fn map_value<'a>(entries: &'a [(Value, Value)], key: &str) -> Option<&'a Value> {
    entries
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

fn map_str<'a>(entries: &'a [(Value, Value)], key: &str) -> Option<&'a str> {
    map_value(entries, key).and_then(Value::as_str)
}

fn extract_lock_tokens(entries: &[(Value, Value)]) -> Vec<LockToken> {
    map_value(entries, "lock-tokens")
        .and_then(Value::as_list)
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
        .unwrap_or_default()
}

fn extract_sequence_numbers(entries: &[(Value, Value)]) -> Vec<SequenceNumber> {
    map_value(entries, "sequence-numbers")
        .and_then(Value::as_list)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_i64)
                .map(SequenceNumber)
                .collect()
        })
        .unwrap_or_default()
}

fn ok_response(
    correlation_id: Option<Value>,
    status_code: i32,
    description: &str,
    body: MessageBody,
) -> AmqpMessage {
    AmqpMessage {
        header: None,
        delivery_annotations: Vec::new(),
        message_annotations: Vec::new(),
        properties: Some(MessageProperties {
            correlation_id,
            ..MessageProperties::default()
        }),
        application_properties: vec![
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
        ],
        body,
    }
}

fn error_response(
    correlation_id: Option<Value>,
    status_code: i32,
    description: &str,
    error_condition: &str,
) -> AmqpMessage {
    let mut msg = ok_response(correlation_id, status_code, description, MessageBody::Empty);
    msg.application_properties.push((
        "errorCondition".to_owned(),
        Value::Symbol(error_condition.to_owned()),
    ));
    msg
}

fn domain_error_response(correlation_id: Option<Value>, err: &ServiceBusError) -> AmqpMessage {
    let code = match err {
        ServiceBusError::MessageLockLost(_) => 410,
        ServiceBusError::EntityNotFound(_) | ServiceBusError::MessageNotFound(_) => 404,
        ServiceBusError::InvalidArgument(_) | ServiceBusError::InvalidEntityName(_) => 400,
        ServiceBusError::Unauthorized(_) => 401,
        ServiceBusError::Storage(_) => 500,
    };
    error_response(correlation_id, code, &err.to_string(), err.amqp_condition())
}

/// Converts between RFC 4122 big-endian UUID bytes and .NET `Guid` mixed-endian bytes.
const fn swap_dotnet_guid(token: LockToken) -> LockToken {
    let b = token.0;
    LockToken([
        b[3], b[2], b[1], b[0], b[5], b[4], b[7], b[6], b[8], b[9], b[10], b[11], b[12], b[13],
        b[14], b[15],
    ])
}
