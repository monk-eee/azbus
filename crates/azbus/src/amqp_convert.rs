//! Conversions between `azbus-amqp` wire messages and Azbus domain models.

use crate::wire::{BrokerMessage, LockToken, NewMessage, PropertyValue};
use azbus_amqp::{AmqpMessage, MessageBody, MessageHeader, MessageProperties, Value, encode_value};
use std::collections::BTreeMap;

/// Converts an inbound [`AmqpMessage`] into a domain [`NewMessage`].
pub fn amqp_to_new_message(mut msg: AmqpMessage) -> NewMessage {
    let mut props = BTreeMap::new();
    for (k, v) in &msg.application_properties {
        props.insert(k.clone(), amqp_to_property(v));
    }
    let partition_key = msg
        .message_annotations
        .iter()
        .find(|(k, _)| k.as_str() == Some("x-opt-partition-key"))
        .and_then(|(_, v)| v.as_str())
        .map(str::to_owned);
    let scheduled_enqueue_ms = msg
        .message_annotations
        .iter()
        .find(|(k, _)| k.as_str() == Some("x-opt-scheduled-enqueue-time"))
        .and_then(|(_, v)| v.as_i64());
    let body = match std::mem::replace(&mut msg.body, MessageBody::Empty) {
        MessageBody::Empty => Vec::new(),
        MessageBody::Data(mut chunks) if chunks.len() == 1 => std::mem::take(&mut chunks[0]),
        MessageBody::Data(chunks) => chunks.concat(),
        MessageBody::Value(Value::Binary(b)) => b,
        MessageBody::Value(Value::String(s)) => s.into_bytes(),
        MessageBody::Value(other) => {
            let mut raw = Vec::new();
            encode_value(&other, &mut raw);
            raw
        }
        MessageBody::Sequence(seqs) => {
            let mut raw = Vec::new();
            for seq in seqs {
                encode_value(&Value::List(seq), &mut raw);
            }
            raw
        }
    };
    let p = msg.properties.as_ref();
    NewMessage {
        message_id: p
            .and_then(|x| x.message_id.as_ref())
            .and_then(value_to_id_string),
        correlation_id: p
            .and_then(|x| x.correlation_id.as_ref())
            .and_then(value_to_id_string),
        session_id: p.and_then(|x| x.group_id.clone()),
        partition_key,
        content_type: p.and_then(|x| x.content_type.clone()),
        subject: p.and_then(|x| x.subject.clone()),
        to: p.and_then(|x| x.to.clone()),
        reply_to: p.and_then(|x| x.reply_to.clone()),
        reply_to_session_id: p.and_then(|x| x.reply_to_group_id.clone()),
        ttl_ms: msg.header.as_ref().and_then(|h| h.ttl_ms).map(u64::from),
        scheduled_enqueue_ms,
        application_properties: props,
        body,
        large_body: None,
    }
}

/// Converts a persisted [`BrokerMessage`] into an outgoing Service Bus [`AmqpMessage`].
pub fn broker_to_amqp_message(msg: BrokerMessage) -> AmqpMessage {
    let mut annotations = vec![
        (
            Value::Symbol("x-opt-sequence-number".to_owned()),
            Value::Long(msg.sequence_number.0),
        ),
        (
            Value::Symbol("x-opt-enqueued-time".to_owned()),
            Value::Timestamp(msg.enqueued_at_ms),
        ),
    ];
    if let Some(locked_until) = msg.locked_until_ms {
        annotations.push((
            Value::Symbol("x-opt-locked-until".to_owned()),
            Value::Timestamp(locked_until),
        ));
    }
    if let Some(pk) = &msg.partition_key {
        annotations.push((
            Value::Symbol("x-opt-partition-key".to_owned()),
            Value::String(pk.clone()),
        ));
    }
    if let Some(scheduled) = msg.scheduled_enqueue_ms {
        annotations.push((
            Value::Symbol("x-opt-scheduled-enqueue-time".to_owned()),
            Value::Timestamp(scheduled),
        ));
    }

    let mut app_props: Vec<(String, Value)> = msg
        .application_properties
        .iter()
        .map(|(k, v)| (k.clone(), property_to_amqp(v)))
        .collect();
    if let Some(reason) = &msg.dead_letter_reason {
        app_props.push(("DeadLetterReason".to_owned(), Value::String(reason.clone())));
    }
    if let Some(desc) = &msg.dead_letter_description {
        app_props.push((
            "DeadLetterErrorDescription".to_owned(),
            Value::String(desc.clone()),
        ));
    }

    let ttl_ms = msg
        .expires_at_ms
        .checked_sub(msg.enqueued_at_ms)
        .and_then(|ms| u32::try_from(ms).ok());

    let mut delivery_annotations = Vec::new();
    if let Some(token) = msg.lock_token {
        delivery_annotations.push((
            Value::Symbol("x-opt-lock-token".to_owned()),
            Value::Uuid(*token.as_bytes()),
        ));
    }

    AmqpMessage {
        header: Some(MessageHeader {
            durable: Some(true),
            priority: None,
            ttl_ms,
            first_acquirer: None,
            delivery_count: msg.delivery_count.saturating_sub(1),
        }),
        delivery_annotations,
        message_annotations: annotations,
        properties: Some(MessageProperties {
            message_id: msg.message_id.clone().map(Value::String),
            to: msg.to.clone(),
            subject: msg.subject.clone(),
            reply_to: msg.reply_to.clone(),
            correlation_id: msg.correlation_id.clone().map(Value::String),
            content_type: msg.content_type.clone(),
            absolute_expiry_time: Some(msg.expires_at_ms),
            creation_time: Some(msg.enqueued_at_ms),
            group_id: msg.session_id.clone(),
            reply_to_group_id: msg.reply_to_session_id.clone(),
        }),
        application_properties: app_props,
        body: MessageBody::Data(vec![msg.body]),
    }
}

fn value_to_id_string(val: &Value) -> Option<String> {
    match val {
        Value::String(s) | Value::Symbol(s) => Some(s.clone()),
        Value::Ulong(n) => Some(n.to_string()),
        Value::Uint(n) => Some(n.to_string()),
        Value::Uuid(u) => Some(LockToken(*u).to_uuid_string()),
        _ => None,
    }
}

fn amqp_to_property(val: &Value) -> PropertyValue {
    match val {
        Value::Null => PropertyValue::Null,
        Value::Bool(b) => PropertyValue::Bool(*b),
        Value::Byte(v) => PropertyValue::Int(i64::from(*v)),
        Value::Short(v) => PropertyValue::Int(i64::from(*v)),
        Value::Int(v) => PropertyValue::Int(i64::from(*v)),
        Value::Long(v) => PropertyValue::Int(*v),
        Value::Ubyte(v) => PropertyValue::Int(i64::from(*v)),
        Value::Ushort(v) => PropertyValue::Int(i64::from(*v)),
        Value::Uint(v) => PropertyValue::Int(i64::from(*v)),
        Value::Ulong(v) => PropertyValue::Int(i64::try_from(*v).unwrap_or(i64::MAX)),
        Value::Float(v) => PropertyValue::Float(f64::from(*v)),
        Value::Double(v) => PropertyValue::Float(*v),
        Value::Timestamp(ms) => PropertyValue::TimestampMs(*ms),
        Value::Uuid(u) => PropertyValue::Uuid(*u),
        Value::Binary(b) => PropertyValue::Binary(b.clone()),
        Value::String(s) | Value::Symbol(s) => PropertyValue::String(s.clone()),
        other => {
            let mut raw = Vec::new();
            encode_value(other, &mut raw);
            PropertyValue::Binary(raw)
        }
    }
}

fn property_to_amqp(val: &PropertyValue) -> Value {
    match val {
        PropertyValue::Null => Value::Null,
        PropertyValue::Bool(b) => Value::Bool(*b),
        PropertyValue::Int(v) => Value::Long(*v),
        PropertyValue::Float(v) => Value::Double(*v),
        PropertyValue::String(s) => Value::String(s.clone()),
        PropertyValue::TimestampMs(ms) => Value::Timestamp(*ms),
        PropertyValue::Uuid(u) => Value::Uuid(*u),
        PropertyValue::Binary(b) => Value::Binary(b.clone()),
    }
}
