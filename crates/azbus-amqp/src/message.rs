//! AMQP 1.0 Part 3 message sections, Service Bus `0x80013700` batches, and `$cbs` helpers.

use crate::error::AmqpError;
use std::ops::Range;

use crate::types::{Descriptor, Value, decode_value, encode_value};

pub const DESC_HEADER: u64 = 0x70;
pub const DESC_DELIVERY_ANNOTATIONS: u64 = 0x71;
pub const DESC_MESSAGE_ANNOTATIONS: u64 = 0x72;
pub const DESC_PROPERTIES: u64 = 0x73;
pub const DESC_APPLICATION_PROPERTIES: u64 = 0x74;
pub const DESC_DATA: u64 = 0x75;
pub const DESC_AMQP_SEQUENCE: u64 = 0x76;
pub const DESC_AMQP_VALUE: u64 = 0x77;
pub const DESC_FOOTER: u64 = 0x78;

/// Azure Service Bus batch message-format code (`0x80013700`).
pub const SERVICE_BUS_BATCH_MESSAGE_FORMAT: u32 = 0x8001_3700;

/// AMQP 1.0 message header (`0x70`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MessageHeader {
    pub durable: Option<bool>,
    pub priority: Option<u8>,
    pub ttl_ms: Option<u32>,
    pub first_acquirer: Option<bool>,
    pub delivery_count: u32,
}

/// AMQP 1.0 immutable message properties (`0x73`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MessageProperties {
    pub message_id: Option<Value>,
    pub to: Option<String>,
    pub subject: Option<String>,
    pub reply_to: Option<String>,
    pub correlation_id: Option<Value>,
    pub content_type: Option<String>,
    pub absolute_expiry_time: Option<i64>,
    pub creation_time: Option<i64>,
    pub group_id: Option<String>,
    pub reply_to_group_id: Option<String>,
}

/// Decoded AMQP 1.0 message body.
#[derive(Debug, Clone, PartialEq)]
pub enum MessageBody {
    Empty,
    Data(Vec<Vec<u8>>),
    Value(Value),
    Sequence(Vec<Vec<Value>>),
}

/// Decoded AMQP 1.0 bare/annotated message.
#[derive(Debug, Clone, PartialEq)]
pub struct AmqpMessage {
    pub header: Option<MessageHeader>,
    pub delivery_annotations: Vec<(Value, Value)>,
    pub message_annotations: Vec<(Value, Value)>,
    pub properties: Option<MessageProperties>,
    pub application_properties: Vec<(String, Value)>,
    pub body: MessageBody,
}

impl Default for AmqpMessage {
    fn default() -> Self {
        Self {
            header: None,
            delivery_annotations: Vec::new(),
            message_annotations: Vec::new(),
            properties: None,
            application_properties: Vec::new(),
            body: MessageBody::Empty,
        }
    }
}

impl AmqpMessage {
    /// Decodes an AMQP 1.0 message from its section-sequence wire payload.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if any section is truncated or malformed.
    pub fn decode(bytes: &[u8]) -> Result<Self, AmqpError> {
        let (mut msg, data) = Self::decode_sections(bytes)?;
        if !data.is_empty() {
            let chunks = data.into_iter().map(|range| bytes[range].to_vec());
            msg.body = MessageBody::Data(chunks.collect());
        }
        Ok(msg)
    }

    /// Like [`Self::decode`], but keeps a large body where it is instead of copying it.
    ///
    /// # Errors
    ///
    /// As for [`Self::decode`].
    pub fn decode_owned(mut bytes: Vec<u8>) -> Result<Self, AmqpError> {
        let (mut msg, data) = Self::decode_sections(&bytes)?;
        let [range] = data.as_slice() else {
            return Self::decode(&bytes);
        };
        bytes.truncate(range.end);
        bytes.drain(..range.start);
        msg.body = MessageBody::Data(vec![bytes]);
        Ok(msg)
    }

    /// Everything but the data sections, and where those are in `bytes`.
    fn decode_sections(bytes: &[u8]) -> Result<(Self, Vec<Range<usize>>), AmqpError> {
        let mut msg = Self::default();
        let mut data_chunks = Vec::new();
        let mut rest = bytes;
        while !rest.is_empty() {
            if let Some((start, end)) = data_section(rest)? {
                let offset = bytes.len() - rest.len();
                data_chunks.push(offset + start..offset + end);
                rest = &rest[end..];
                continue;
            }
            let (section, after) = decode_value(rest)?;
            rest = after;
            let Value::Described(desc, inner) = section else {
                return Err(AmqpError::InvalidPerformative(
                    "message section must be described".to_owned(),
                ));
            };
            match desc.as_ref() {
                Descriptor::Code(DESC_HEADER) => {
                    if let Some(fields) = inner.as_list() {
                        msg.header = Some(MessageHeader {
                            durable: fields.first().and_then(Value::as_bool),
                            priority: fields.get(1).and_then(Value::as_u8),
                            ttl_ms: fields.get(2).and_then(Value::as_u32),
                            first_acquirer: fields.get(3).and_then(Value::as_bool),
                            delivery_count: fields.get(4).and_then(Value::as_u32).unwrap_or(0),
                        });
                    }
                }
                Descriptor::Code(DESC_MESSAGE_ANNOTATIONS) => {
                    if let Some(entries) = inner.as_map() {
                        msg.message_annotations = entries.to_vec();
                    }
                }
                Descriptor::Code(DESC_PROPERTIES) => {
                    if let Some(fields) = inner.as_list() {
                        msg.properties = Some(MessageProperties {
                            message_id: fields
                                .first()
                                .filter(|v| !matches!(v, Value::Null))
                                .cloned(),
                            to: fields.get(2).and_then(Value::as_str).map(str::to_owned),
                            subject: fields.get(3).and_then(Value::as_str).map(str::to_owned),
                            reply_to: fields.get(4).and_then(Value::as_str).map(str::to_owned),
                            correlation_id: fields
                                .get(5)
                                .filter(|v| !matches!(v, Value::Null))
                                .cloned(),
                            content_type: fields.get(6).and_then(Value::as_str).map(str::to_owned),
                            absolute_expiry_time: fields.get(8).and_then(Value::as_i64),
                            creation_time: fields.get(9).and_then(Value::as_i64),
                            group_id: fields.get(10).and_then(Value::as_str).map(str::to_owned),
                            reply_to_group_id: fields
                                .get(12)
                                .and_then(Value::as_str)
                                .map(str::to_owned),
                        });
                    }
                }
                Descriptor::Code(DESC_APPLICATION_PROPERTIES) => {
                    if let Some(entries) = inner.as_map() {
                        for (k, v) in entries {
                            if let Some(key) = k.as_str() {
                                msg.application_properties.push((key.to_owned(), v.clone()));
                            }
                        }
                    }
                }
                Descriptor::Code(DESC_DATA) => {
                    // An unusual encoding of the descriptor. The bytes still come last.
                    if let Some(data) = inner.as_bytes() {
                        let end = bytes.len() - rest.len();
                        data_chunks.push(end - data.len()..end);
                    }
                }
                Descriptor::Code(DESC_AMQP_VALUE) => {
                    msg.body = MessageBody::Value(*inner);
                }
                Descriptor::Code(DESC_AMQP_SEQUENCE) => {
                    if let Some(seq) = inner.as_list() {
                        match &mut msg.body {
                            MessageBody::Sequence(existing) => existing.push(seq.to_vec()),
                            _ => msg.body = MessageBody::Sequence(vec![seq.to_vec()]),
                        }
                    }
                }
                Descriptor::Code(DESC_DELIVERY_ANNOTATIONS) => {
                    if let Some(entries) = inner.as_map() {
                        msg.delivery_annotations = entries.to_vec();
                    }
                }
                Descriptor::Code(DESC_FOOTER) => {}
                _ => {}
            }
        }
        Ok((msg, data_chunks))
    }

    /// Like [`Self::encode`], but puts the other sections in front of a single data section
    /// instead of copying it.
    pub fn into_encoded(mut self) -> Vec<u8> {
        match &mut self.body {
            MessageBody::Data(chunks) if chunks.len() == 1 => {
                let mut data = std::mem::take(&mut chunks[0]);
                self.body = MessageBody::Empty;
                let mut front = self.encode();
                push_data_header(data.len(), &mut front);
                data.reserve_exact(front.len());
                data.splice(..0, front);
                data
            }
            _ => self.encode(),
        }
    }

    /// Encodes the AMQP message into its wire section sequence.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(header) = &self.header {
            let value = Value::described_list(
                DESC_HEADER,
                vec![
                    header.durable.map_or(Value::Null, Value::Bool),
                    header.priority.map_or(Value::Null, Value::Ubyte),
                    header.ttl_ms.map_or(Value::Null, Value::Uint),
                    header.first_acquirer.map_or(Value::Null, Value::Bool),
                    Value::Uint(header.delivery_count),
                ],
            );
            encode_value(&value, &mut out);
        }
        if !self.delivery_annotations.is_empty() {
            let value = Value::Described(
                Box::new(Descriptor::Code(DESC_DELIVERY_ANNOTATIONS)),
                Box::new(Value::Map(self.delivery_annotations.clone())),
            );
            encode_value(&value, &mut out);
        }
        if !self.message_annotations.is_empty() {
            let value = Value::Described(
                Box::new(Descriptor::Code(DESC_MESSAGE_ANNOTATIONS)),
                Box::new(Value::Map(self.message_annotations.clone())),
            );
            encode_value(&value, &mut out);
        }
        if let Some(props) = &self.properties {
            let value = Value::described_list(
                DESC_PROPERTIES,
                vec![
                    props.message_id.clone().unwrap_or(Value::Null),
                    Value::Null, // user-id
                    props
                        .to
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                    props
                        .subject
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                    props
                        .reply_to
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                    props.correlation_id.clone().unwrap_or(Value::Null),
                    props
                        .content_type
                        .as_ref()
                        .map_or(Value::Null, |v| Value::Symbol(v.clone())),
                    Value::Null, // content-encoding
                    props
                        .absolute_expiry_time
                        .map_or(Value::Null, Value::Timestamp),
                    props.creation_time.map_or(Value::Null, Value::Timestamp),
                    props
                        .group_id
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                    Value::Null, // group-sequence
                    props
                        .reply_to_group_id
                        .as_ref()
                        .map_or(Value::Null, |v| Value::String(v.clone())),
                ],
            );
            encode_value(&value, &mut out);
        }
        if !self.application_properties.is_empty() {
            let entries = self
                .application_properties
                .iter()
                .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                .collect();
            let value = Value::Described(
                Box::new(Descriptor::Code(DESC_APPLICATION_PROPERTIES)),
                Box::new(Value::Map(entries)),
            );
            encode_value(&value, &mut out);
        }
        match &self.body {
            MessageBody::Empty => {}
            MessageBody::Data(chunks) => {
                for chunk in chunks {
                    push_data_header(chunk.len(), &mut out);
                    out.extend_from_slice(chunk);
                }
            }
            MessageBody::Value(val) => {
                let value = Value::Described(
                    Box::new(Descriptor::Code(DESC_AMQP_VALUE)),
                    Box::new(val.clone()),
                );
                encode_value(&value, &mut out);
            }
            MessageBody::Sequence(seqs) => {
                for seq in seqs {
                    let value = Value::Described(
                        Box::new(Descriptor::Code(DESC_AMQP_SEQUENCE)),
                        Box::new(Value::List(seq.clone())),
                    );
                    encode_value(&value, &mut out);
                }
            }
        }
        out
    }

    /// Decodes a `Transfer` payload into one or more [`AmqpMessage`]s, unpacking
    /// Azure Service Bus batch payloads (`message-format = 0x80013700`).
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if the outer payload or any batched inner message is malformed.
    pub fn decode_transfer_payload(
        message_format: u32,
        payload: Vec<u8>,
    ) -> Result<Vec<Self>, AmqpError> {
        if message_format == SERVICE_BUS_BATCH_MESSAGE_FORMAT {
            let outer = Self::decode_owned(payload)?;
            match outer.body {
                MessageBody::Data(entries) => {
                    let mut out = Vec::with_capacity(entries.len());
                    for entry in entries {
                        out.push(Self::decode_owned(entry)?);
                    }
                    Ok(out)
                }
                _ => Ok(vec![outer]),
            }
        } else {
            Ok(vec![Self::decode_owned(payload)?])
        }
    }
}

/// Where the bytes of a data section with the usual encoding start and end, if one is next.
fn data_section(bytes: &[u8]) -> Result<Option<(usize, usize)>, AmqpError> {
    let (start, len) = match bytes {
        [0x00, 0x53, 0x75, 0xa0, len, ..] => (5, usize::from(*len)),
        [0x00, 0x53, 0x75, 0xb0, a, b, c, d, ..] => {
            (8, u32::from_be_bytes([*a, *b, *c, *d]) as usize)
        }
        _ => return Ok(None),
    };
    let end = start + len;
    if end > bytes.len() {
        return Err(AmqpError::Truncated);
    }
    Ok(Some((start, end)))
}

fn push_data_header(len: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(&[0x00, 0x53, 0x75]);
    if let Ok(len) = u8::try_from(len) {
        out.extend_from_slice(&[0xa0, len]);
    } else {
        out.push(0xb0);
        out.extend_from_slice(&u32::try_from(len).unwrap_or(u32::MAX).to_be_bytes());
    }
}

/// Decoded `$cbs` `put-token` request message.
#[derive(Debug, Clone, PartialEq)]
pub struct CbsRequest {
    pub message_id: Option<Value>,
    pub reply_to: Option<String>,
    pub operation: String,
    pub token_type: Option<String>,
    pub audience: Option<String>,
}

impl CbsRequest {
    /// Extracts a `$cbs` request from an [`AmqpMessage`].
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::InvalidPerformative`] if `operation` is missing.
    pub fn from_message(msg: &AmqpMessage) -> Result<Self, AmqpError> {
        let mut operation = None;
        let mut token_type = None;
        let mut audience = None;
        for (k, v) in &msg.application_properties {
            match k.as_str() {
                "operation" => operation = v.as_str().map(str::to_owned),
                "type" => token_type = v.as_str().map(str::to_owned),
                "name" => audience = v.as_str().map(str::to_owned),
                _ => {}
            }
        }
        let operation = operation.ok_or_else(|| {
            AmqpError::InvalidPerformative("$cbs message missing `operation` property".to_owned())
        })?;
        Ok(Self {
            message_id: msg.properties.as_ref().and_then(|p| p.message_id.clone()),
            reply_to: msg.properties.as_ref().and_then(|p| p.reply_to.clone()),
            operation,
            token_type,
            audience,
        })
    }

    /// Builds a `$cbs` response message carrying `status-code` and `status-description`.
    pub fn response(&self, status_code: i32, description: impl Into<String>) -> AmqpMessage {
        AmqpMessage {
            header: None,
            delivery_annotations: Vec::new(),
            message_annotations: Vec::new(),
            properties: Some(MessageProperties {
                correlation_id: self.message_id.clone(),
                ..MessageProperties::default()
            }),
            application_properties: vec![
                ("status-code".to_owned(), Value::Int(status_code)),
                (
                    "status-description".to_owned(),
                    Value::String(description.into()),
                ),
            ],
            body: MessageBody::Empty,
        }
    }
}
