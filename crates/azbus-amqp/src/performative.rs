//! AMQP 1.0 Part 2 transport performatives and Part 3 delivery states.

use crate::error::AmqpError;
use crate::types::{Descriptor, Value, decode_value, encode_value};

pub const DESC_OPEN: u64 = 0x10;
pub const DESC_BEGIN: u64 = 0x11;
pub const DESC_ATTACH: u64 = 0x12;
pub const DESC_FLOW: u64 = 0x13;
pub const DESC_TRANSFER: u64 = 0x14;
pub const DESC_DISPOSITION: u64 = 0x15;
pub const DESC_DETACH: u64 = 0x16;
pub const DESC_END: u64 = 0x17;
pub const DESC_CLOSE: u64 = 0x18;
pub const DESC_ERROR: u64 = 0x1d;

pub const DESC_ACCEPTED: u64 = 0x24;
pub const DESC_REJECTED: u64 = 0x25;
pub const DESC_RELEASED: u64 = 0x26;
pub const DESC_MODIFIED: u64 = 0x27;
pub const DESC_SOURCE: u64 = 0x28;
pub const DESC_TARGET: u64 = 0x29;
pub const DESC_COORDINATOR: u64 = 0x30;
pub const DESC_DECLARE: u64 = 0x31;
pub const DESC_DISCHARGE: u64 = 0x32;
pub const DESC_DECLARED: u64 = 0x33;
pub const DESC_TRANSACTIONAL_STATE: u64 = 0x34;

/// AMQP link role (false = sender, true = receiver).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Sender,
    Receiver,
}

impl Role {
    pub const fn as_bool(self) -> bool {
        matches!(self, Self::Receiver)
    }

    pub const fn from_bool(b: bool) -> Self {
        if b { Self::Receiver } else { Self::Sender }
    }

    pub const fn opposite(self) -> Self {
        match self {
            Self::Sender => Self::Receiver,
            Self::Receiver => Self::Sender,
        }
    }
}

/// AMQP `error` (descriptor `0x1d`).
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorCondition {
    pub condition: String,
    pub description: Option<String>,
    pub info: Vec<(Value, Value)>,
}

impl ErrorCondition {
    pub fn new(condition: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            condition: condition.into(),
            description: Some(description.into()),
            info: Vec::new(),
        }
    }

    pub fn to_value(&self) -> Value {
        let mut fields = vec![Value::Symbol(self.condition.clone())];
        fields.push(
            self.description
                .as_ref()
                .map_or(Value::Null, |d| Value::String(d.clone())),
        );
        // Always present: the Python SDK reads this field and waits forever without it.
        fields.push(if self.info.is_empty() {
            Value::Null
        } else {
            Value::Map(self.info.clone())
        });
        Value::described_list(DESC_ERROR, fields)
    }

    pub fn from_value(val: &Value) -> Option<Self> {
        let Value::Described(desc, inner) = val else {
            return None;
        };
        if !matches!(desc.as_ref(), Descriptor::Code(DESC_ERROR)) {
            return None;
        }
        let fields = inner.as_list()?;
        let condition = fields.first()?.as_str()?.to_owned();
        let description = fields.get(1).and_then(Value::as_str).map(str::to_owned);
        let info = fields
            .get(2)
            .and_then(Value::as_map)
            .map(<[(Value, Value)]>::to_vec)
            .unwrap_or_default();
        Some(Self {
            condition,
            description,
            info,
        })
    }
}

/// AMQP `source` (`0x28`) or `target` (`0x29`) terminus.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Terminus {
    pub address: Option<String>,
    pub durable: Option<u32>,
    pub expiry_policy: Option<String>,
    pub timeout: Option<u32>,
    pub dynamic: bool,
    /// Optional AMQP `source.filter` map (field 7 on `0x28`, e.g. `com.microsoft:session-filter`).
    pub filter: Vec<(Value, Value)>,
}

impl Terminus {
    pub fn with_address(address: impl Into<String>) -> Self {
        Self {
            address: Some(address.into()),
            ..Self::default()
        }
    }

    pub fn to_value(&self, descriptor: u64) -> Value {
        let mut fields = vec![
            self.address
                .as_ref()
                .map_or(Value::Null, |a| Value::String(a.clone())),
            self.durable.map_or(Value::Null, Value::Uint),
            self.expiry_policy
                .as_ref()
                .map_or(Value::Null, |p| Value::Symbol(p.clone())),
            self.timeout.map_or(Value::Null, Value::Uint),
            Value::Bool(self.dynamic),
        ];
        if descriptor == DESC_SOURCE && !self.filter.is_empty() {
            fields.push(Value::Null); // 5: dynamic-node-properties
            fields.push(Value::Null); // 6: distribution-mode
            fields.push(Value::Map(self.filter.clone())); // 7: filter
        }
        Value::described_list(descriptor, fields)
    }

    pub fn from_value(val: &Value, expected_descriptor: u64) -> Option<Self> {
        let Value::Described(desc, inner) = val else {
            return None;
        };
        if !matches!(desc.as_ref(), Descriptor::Code(c) if *c == expected_descriptor) {
            return None;
        }
        let fields = inner.as_list()?;
        let filter = if expected_descriptor == DESC_SOURCE {
            fields
                .get(7)
                .and_then(Value::as_map)
                .map(<[(Value, Value)]>::to_vec)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        Some(Self {
            address: fields.first().and_then(Value::as_str).map(str::to_owned),
            durable: fields.get(1).and_then(Value::as_u32),
            expiry_policy: fields.get(2).and_then(Value::as_str).map(str::to_owned),
            timeout: fields.get(3).and_then(Value::as_u32),
            dynamic: fields.get(4).and_then(Value::as_bool).unwrap_or(false),
            filter,
        })
    }
}

/// AMQP Part 3 & Part 4 delivery state / outcome.
#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    Accepted,
    Rejected {
        error: Option<ErrorCondition>,
    },
    Released,
    Modified {
        delivery_failed: bool,
        undeliverable_here: bool,
        message_annotations: Vec<(Value, Value)>,
    },
    /// AMQP Part 4 `declared` (`0x33`) outcome returning a newly allocated `txn-id`.
    Declared {
        txn_id: Vec<u8>,
    },
    /// AMQP Part 4 `transactional-state` (`0x34`) associating a delivery with `txn-id`.
    Transactional {
        txn_id: Vec<u8>,
        outcome: Option<Box<DeliveryState>>,
    },
}

/// Decoded AMQP Part 4 coordinator message command (`Declare` `0x31` or `Discharge` `0x32`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionCommand {
    Declare,
    Discharge { txn_id: Vec<u8>, fail: bool },
}

impl TransactionCommand {
    /// Decodes a `Declare` or `Discharge` described value from a coordinator message body.
    pub fn from_value(val: &Value) -> Option<Self> {
        let Value::Described(desc, inner) = val else {
            return None;
        };
        let fields = inner.as_list().unwrap_or(&[]);
        match desc.as_ref() {
            Descriptor::Code(DESC_DECLARE) => Some(Self::Declare),
            Descriptor::Code(DESC_DISCHARGE) => {
                let txn_id = fields.first()?.as_bytes()?.to_vec();
                let fail = fields.get(1).and_then(Value::as_bool).unwrap_or(false);
                Some(Self::Discharge { txn_id, fail })
            }
            _ => None,
        }
    }

    /// Encodes the command as a described AMQP value for tests/clients.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Declare => Value::described_list(DESC_DECLARE, Vec::new()),
            Self::Discharge { txn_id, fail } => Value::described_list(
                DESC_DISCHARGE,
                vec![Value::Binary(txn_id.clone()), Value::Bool(*fail)],
            ),
        }
    }
}

impl DeliveryState {
    pub fn to_value(&self) -> Value {
        match self {
            Self::Accepted => Value::described_list(DESC_ACCEPTED, Vec::new()),
            Self::Rejected { error } => Value::described_list(
                DESC_REJECTED,
                error.as_ref().map_or_else(Vec::new, |e| vec![e.to_value()]),
            ),
            Self::Released => Value::described_list(DESC_RELEASED, Vec::new()),
            Self::Modified {
                delivery_failed,
                undeliverable_here,
                message_annotations,
            } => {
                let mut fields = vec![
                    Value::Bool(*delivery_failed),
                    Value::Bool(*undeliverable_here),
                ];
                if !message_annotations.is_empty() {
                    fields.push(Value::Map(message_annotations.clone()));
                }
                Value::described_list(DESC_MODIFIED, fields)
            }
            Self::Declared { txn_id } => {
                Value::described_list(DESC_DECLARED, vec![Value::Binary(txn_id.clone())])
            }
            Self::Transactional { txn_id, outcome } => Value::described_list(
                DESC_TRANSACTIONAL_STATE,
                vec![
                    Value::Binary(txn_id.clone()),
                    outcome.as_ref().map_or(Value::Null, |o| o.to_value()),
                ],
            ),
        }
    }

    pub fn from_value(val: &Value) -> Option<Self> {
        let Value::Described(desc, inner) = val else {
            return None;
        };
        let fields = inner.as_list().unwrap_or(&[]);
        match desc.as_ref() {
            Descriptor::Code(DESC_ACCEPTED) => Some(Self::Accepted),
            Descriptor::Code(DESC_REJECTED) => Some(Self::Rejected {
                error: fields.first().and_then(ErrorCondition::from_value),
            }),
            Descriptor::Code(DESC_RELEASED) => Some(Self::Released),
            Descriptor::Code(DESC_MODIFIED) => Some(Self::Modified {
                delivery_failed: fields.first().and_then(Value::as_bool).unwrap_or(false),
                undeliverable_here: fields.get(1).and_then(Value::as_bool).unwrap_or(false),
                message_annotations: fields
                    .get(2)
                    .and_then(Value::as_map)
                    .map(<[(Value, Value)]>::to_vec)
                    .unwrap_or_default(),
            }),
            Descriptor::Code(DESC_DECLARED) => Some(Self::Declared {
                txn_id: fields.first()?.as_bytes()?.to_vec(),
            }),
            Descriptor::Code(DESC_TRANSACTIONAL_STATE) => Some(Self::Transactional {
                txn_id: fields.first()?.as_bytes()?.to_vec(),
                outcome: fields.get(1).and_then(Self::from_value).map(Box::new),
            }),
            _ => None,
        }
    }
}

/// A performative with all its fields. AMQP allows leaving out empty ones at the end, but the
/// Python SDK before 7.15.0 reads them by position and fails if they are missing.
fn complete(descriptor: u64, mut fields: Vec<Value>) -> Value {
    let count = match descriptor {
        DESC_OPEN => 10,
        DESC_BEGIN => 8,
        DESC_ATTACH => 14,
        DESC_FLOW | DESC_TRANSFER => 11,
        DESC_DISPOSITION => 6,
        DESC_DETACH => 3,
        _ => 1,
    };
    fields.resize(count, Value::Null);
    Value::described_list(descriptor, fields)
}

/// Decoded AMQP 1.0 transport performative (plus trailing payload for `Transfer`).
#[derive(Debug, Clone, PartialEq)]
pub enum Performative {
    Open(Open),
    Begin(Begin),
    Attach(Attach),
    Flow(Flow),
    Transfer(Transfer),
    Disposition(Disposition),
    Detach(Detach),
    End { error: Option<ErrorCondition> },
    Close { error: Option<ErrorCondition> },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Open {
    pub container_id: String,
    pub hostname: Option<String>,
    pub max_frame_size: u32,
    pub channel_max: u16,
    pub idle_timeout_ms: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Begin {
    pub remote_channel: Option<u16>,
    pub next_outgoing_id: u32,
    pub incoming_window: u32,
    pub outgoing_window: u32,
    pub handle_max: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Attach {
    pub name: String,
    pub handle: u32,
    pub role: Role,
    pub snd_settle_mode: Option<u8>,
    pub rcv_settle_mode: Option<u8>,
    pub source: Option<Terminus>,
    pub target: Option<Terminus>,
    pub is_coordinator: bool,
    pub initial_delivery_count: Option<u32>,
    pub max_message_size: Option<u64>,
    pub properties: Vec<(Value, Value)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Flow {
    pub next_incoming_id: Option<u32>,
    pub incoming_window: u32,
    pub next_outgoing_id: u32,
    pub outgoing_window: u32,
    pub handle: Option<u32>,
    pub delivery_count: Option<u32>,
    pub link_credit: Option<u32>,
    pub available: Option<u32>,
    pub drain: bool,
    pub echo: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Transfer {
    pub handle: u32,
    pub delivery_id: Option<u32>,
    pub delivery_tag: Option<Vec<u8>>,
    pub message_format: u32,
    pub settled: bool,
    pub more: bool,
    pub state: Option<DeliveryState>,
    /// The sender gave up on this delivery; its payload must be ignored.
    pub aborted: bool,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Disposition {
    pub role: Role,
    pub first: u32,
    pub last: Option<u32>,
    pub settled: bool,
    pub state: Option<DeliveryState>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Detach {
    pub handle: u32,
    pub closed: bool,
    pub error: Option<ErrorCondition>,
}

impl Performative {
    /// Encodes the performative (and trailing payload for `Transfer`) into AMQP frame body bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Open(open) => {
                let value = complete(
                    DESC_OPEN,
                    vec![
                        Value::String(open.container_id.clone()),
                        open.hostname
                            .as_ref()
                            .map_or(Value::Null, |h| Value::String(h.clone())),
                        Value::Uint(open.max_frame_size),
                        Value::Ushort(open.channel_max),
                        open.idle_timeout_ms.map_or(Value::Null, Value::Uint),
                    ],
                );
                encode_value(&value, &mut out);
            }
            Self::Begin(begin) => {
                let value = complete(
                    DESC_BEGIN,
                    vec![
                        begin.remote_channel.map_or(Value::Null, Value::Ushort),
                        Value::Uint(begin.next_outgoing_id),
                        Value::Uint(begin.incoming_window),
                        Value::Uint(begin.outgoing_window),
                        Value::Uint(begin.handle_max),
                    ],
                );
                encode_value(&value, &mut out);
            }
            Self::Attach(attach) => {
                let mut fields = vec![
                    Value::String(attach.name.clone()),
                    Value::Uint(attach.handle),
                    Value::Bool(attach.role.as_bool()),
                    attach.snd_settle_mode.map_or(Value::Null, Value::Ubyte),
                    attach.rcv_settle_mode.map_or(Value::Null, Value::Ubyte),
                    attach
                        .source
                        .as_ref()
                        .map_or(Value::Null, |s| s.to_value(DESC_SOURCE)),
                    if attach.is_coordinator {
                        Value::described_list(DESC_COORDINATOR, Vec::new())
                    } else {
                        attach
                            .target
                            .as_ref()
                            .map_or(Value::Null, |t| t.to_value(DESC_TARGET))
                    },
                    Value::Null, // unsettled
                    Value::Null, // incomplete-unsettled
                    attach
                        .initial_delivery_count
                        .map_or(Value::Null, Value::Uint),
                    attach.max_message_size.map_or(Value::Null, Value::Ulong),
                ];
                if !attach.properties.is_empty() {
                    fields.push(Value::Null); // offered-capabilities
                    fields.push(Value::Null); // desired-capabilities
                    fields.push(Value::Map(attach.properties.clone())); // properties
                }
                let value = complete(DESC_ATTACH, fields);
                encode_value(&value, &mut out);
            }
            Self::Flow(flow) => {
                let value = complete(
                    DESC_FLOW,
                    vec![
                        flow.next_incoming_id.map_or(Value::Null, Value::Uint),
                        Value::Uint(flow.incoming_window),
                        Value::Uint(flow.next_outgoing_id),
                        Value::Uint(flow.outgoing_window),
                        flow.handle.map_or(Value::Null, Value::Uint),
                        flow.delivery_count.map_or(Value::Null, Value::Uint),
                        flow.link_credit.map_or(Value::Null, Value::Uint),
                        flow.available.map_or(Value::Null, Value::Uint),
                        Value::Bool(flow.drain),
                        Value::Bool(flow.echo),
                    ],
                );
                encode_value(&value, &mut out);
            }
            Self::Transfer(tx) => {
                let mut fields = vec![
                    Value::Uint(tx.handle),
                    tx.delivery_id.map_or(Value::Null, Value::Uint),
                    tx.delivery_tag
                        .as_ref()
                        .map_or(Value::Null, |t| Value::Binary(t.clone())),
                    Value::Uint(tx.message_format),
                    Value::Bool(tx.settled),
                    Value::Bool(tx.more),
                ];
                if tx.state.is_some() || tx.aborted {
                    fields.push(Value::Null); // 6: rcv-settle-mode
                    fields.push(
                        tx.state
                            .as_ref()
                            .map_or(Value::Null, DeliveryState::to_value),
                    ); // 7: state
                }
                if tx.aborted {
                    fields.push(Value::Null); // 8: resume
                    fields.push(Value::Bool(true)); // 9: aborted
                }
                let value = complete(DESC_TRANSFER, fields);
                encode_value(&value, &mut out);
                out.extend_from_slice(&tx.payload);
            }
            Self::Disposition(disp) => {
                let value = complete(
                    DESC_DISPOSITION,
                    vec![
                        Value::Bool(disp.role.as_bool()),
                        Value::Uint(disp.first),
                        disp.last.map_or(Value::Null, Value::Uint),
                        Value::Bool(disp.settled),
                        disp.state
                            .as_ref()
                            .map_or(Value::Null, DeliveryState::to_value),
                    ],
                );
                encode_value(&value, &mut out);
            }
            Self::Detach(detach) => {
                let value = complete(
                    DESC_DETACH,
                    vec![
                        Value::Uint(detach.handle),
                        Value::Bool(detach.closed),
                        detach
                            .error
                            .as_ref()
                            .map_or(Value::Null, ErrorCondition::to_value),
                    ],
                );
                encode_value(&value, &mut out);
            }
            Self::End { error } => {
                let fields = error.as_ref().map_or_else(Vec::new, |e| vec![e.to_value()]);
                encode_value(&complete(DESC_END, fields), &mut out);
            }
            Self::Close { error } => {
                let fields = error.as_ref().map_or_else(Vec::new, |e| vec![e.to_value()]);
                encode_value(&complete(DESC_CLOSE, fields), &mut out);
            }
        }
        out
    }

    /// Decodes an AMQP frame body into a [`Performative`].
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if the body is malformed or uses an unrecognized descriptor.
    pub fn decode(body: &[u8]) -> Result<Self, AmqpError> {
        let (value, trailing) = decode_value(body)?;
        let Value::Described(desc, inner) = value else {
            return Err(AmqpError::InvalidPerformative(
                "performative must be a described list".to_owned(),
            ));
        };
        let fields = inner.as_list().ok_or_else(|| {
            AmqpError::InvalidPerformative("performative value must be a list".to_owned())
        })?;
        match desc.as_ref() {
            Descriptor::Code(DESC_OPEN) => Ok(Self::Open(Open {
                container_id: fields
                    .first()
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                hostname: fields.get(1).and_then(Value::as_str).map(str::to_owned),
                max_frame_size: fields.get(2).and_then(Value::as_u32).unwrap_or(u32::MAX),
                channel_max: fields.get(3).and_then(Value::as_u16).unwrap_or(u16::MAX),
                idle_timeout_ms: fields.get(4).and_then(Value::as_u32),
            })),
            Descriptor::Code(DESC_BEGIN) => Ok(Self::Begin(Begin {
                remote_channel: fields.first().and_then(Value::as_u16),
                next_outgoing_id: fields.get(1).and_then(Value::as_u32).unwrap_or(0),
                incoming_window: fields.get(2).and_then(Value::as_u32).unwrap_or(2048),
                outgoing_window: fields.get(3).and_then(Value::as_u32).unwrap_or(2048),
                handle_max: fields.get(4).and_then(Value::as_u32).unwrap_or(u32::MAX),
            })),
            Descriptor::Code(DESC_ATTACH) => {
                let name = fields
                    .first()
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        AmqpError::InvalidPerformative("Attach missing name".to_owned())
                    })?
                    .to_owned();
                let handle = fields.get(1).and_then(Value::as_u32).ok_or_else(|| {
                    AmqpError::InvalidPerformative("Attach missing handle".to_owned())
                })?;
                let role =
                    Role::from_bool(fields.get(2).and_then(Value::as_bool).ok_or_else(|| {
                        AmqpError::InvalidPerformative("Attach missing role".to_owned())
                    })?);
                let is_coordinator = matches!(
                    fields.get(6),
                    Some(Value::Described(d, _)) if matches!(d.as_ref(), Descriptor::Code(DESC_COORDINATOR))
                );
                Ok(Self::Attach(Attach {
                    name,
                    handle,
                    role,
                    snd_settle_mode: fields.get(3).and_then(Value::as_u8),
                    rcv_settle_mode: fields.get(4).and_then(Value::as_u8),
                    source: fields
                        .get(5)
                        .and_then(|v| Terminus::from_value(v, DESC_SOURCE)),
                    target: fields
                        .get(6)
                        .and_then(|v| Terminus::from_value(v, DESC_TARGET)),
                    is_coordinator,
                    initial_delivery_count: fields.get(9).and_then(Value::as_u32),
                    max_message_size: fields.get(10).and_then(Value::as_u64),
                    properties: fields
                        .get(13)
                        .and_then(Value::as_map)
                        .map(<[(Value, Value)]>::to_vec)
                        .unwrap_or_default(),
                }))
            }
            Descriptor::Code(DESC_FLOW) => Ok(Self::Flow(Flow {
                next_incoming_id: fields.first().and_then(Value::as_u32),
                incoming_window: fields.get(1).and_then(Value::as_u32).unwrap_or(2048),
                next_outgoing_id: fields.get(2).and_then(Value::as_u32).unwrap_or(0),
                outgoing_window: fields.get(3).and_then(Value::as_u32).unwrap_or(2048),
                handle: fields.get(4).and_then(Value::as_u32),
                delivery_count: fields.get(5).and_then(Value::as_u32),
                link_credit: fields.get(6).and_then(Value::as_u32),
                available: fields.get(7).and_then(Value::as_u32),
                drain: fields.get(8).and_then(Value::as_bool).unwrap_or(false),
                echo: fields.get(9).and_then(Value::as_bool).unwrap_or(false),
            })),
            Descriptor::Code(DESC_TRANSFER) => {
                let handle = fields.first().and_then(Value::as_u32).ok_or_else(|| {
                    AmqpError::InvalidPerformative("Transfer missing handle".to_owned())
                })?;
                Ok(Self::Transfer(Transfer {
                    handle,
                    delivery_id: fields.get(1).and_then(Value::as_u32),
                    delivery_tag: fields.get(2).and_then(Value::as_bytes).map(<[u8]>::to_vec),
                    message_format: fields.get(3).and_then(Value::as_u32).unwrap_or(0),
                    settled: fields.get(4).and_then(Value::as_bool).unwrap_or(false),
                    more: fields.get(5).and_then(Value::as_bool).unwrap_or(false),
                    state: fields.get(7).and_then(DeliveryState::from_value),
                    aborted: fields.get(9).and_then(Value::as_bool).unwrap_or(false),
                    payload: trailing.to_vec(),
                }))
            }
            Descriptor::Code(DESC_DISPOSITION) => {
                let role =
                    Role::from_bool(fields.first().and_then(Value::as_bool).ok_or_else(|| {
                        AmqpError::InvalidPerformative("Disposition missing role".to_owned())
                    })?);
                let first = fields.get(1).and_then(Value::as_u32).ok_or_else(|| {
                    AmqpError::InvalidPerformative("Disposition missing first".to_owned())
                })?;
                Ok(Self::Disposition(Disposition {
                    role,
                    first,
                    last: fields.get(2).and_then(Value::as_u32),
                    settled: fields.get(3).and_then(Value::as_bool).unwrap_or(false),
                    state: fields.get(4).and_then(DeliveryState::from_value),
                }))
            }
            Descriptor::Code(DESC_DETACH) => {
                let handle = fields.first().and_then(Value::as_u32).ok_or_else(|| {
                    AmqpError::InvalidPerformative("Detach missing handle".to_owned())
                })?;
                Ok(Self::Detach(Detach {
                    handle,
                    closed: fields.get(1).and_then(Value::as_bool).unwrap_or(false),
                    error: fields.get(2).and_then(ErrorCondition::from_value),
                }))
            }
            Descriptor::Code(DESC_END) => Ok(Self::End {
                error: fields.first().and_then(ErrorCondition::from_value),
            }),
            Descriptor::Code(DESC_CLOSE) => Ok(Self::Close {
                error: fields.first().and_then(ErrorCondition::from_value),
            }),
            other => Err(AmqpError::InvalidPerformative(format!(
                "unsupported performative descriptor {other:?}"
            ))),
        }
    }
}
