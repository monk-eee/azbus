//! AMQP 1.0 Part 5 SASL frames (`MSSBCBS`, `PLAIN`, `ANONYMOUS`).

use crate::error::AmqpError;
use crate::types::{Descriptor, Value, decode_value, encode_value};

pub const DESC_SASL_MECHANISMS: u64 = 0x40;
pub const DESC_SASL_INIT: u64 = 0x41;
pub const DESC_SASL_OUTCOME: u64 = 0x44;

/// SASL outcome codes (AMQP 1.0 §5.3.3.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslCode {
    Ok = 0,
    Auth = 1,
    Sys = 2,
}

/// Decoded SASL performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaslFrame {
    Mechanisms(Vec<String>),
    Init {
        mechanism: String,
        initial_response: Option<Vec<u8>>,
        hostname: Option<String>,
    },
    Outcome {
        code: SaslCode,
    },
}

impl SaslFrame {
    /// Default Azure Service Bus SASL mechanisms advertised by Azbus.
    ///
    /// Includes `MSSBCBS` (required by .NET `Azure.Messaging.ServiceBus` even under
    /// `UseDevelopmentEmulator=true`), `PLAIN`, and `ANONYMOUS`.
    pub fn default_mechanisms() -> Self {
        Self::Mechanisms(vec![
            "MSSBCBS".to_owned(),
            "PLAIN".to_owned(),
            "ANONYMOUS".to_owned(),
        ])
    }

    /// Encodes the SASL performative into frame body bytes.
    pub fn encode(&self) -> Vec<u8> {
        let value = match self {
            Self::Mechanisms(mechs) => Value::described_list(
                DESC_SASL_MECHANISMS,
                vec![Value::Array(
                    mechs.iter().cloned().map(Value::Symbol).collect(),
                )],
            ),
            Self::Init {
                mechanism,
                initial_response,
                hostname,
            } => Value::described_list(
                DESC_SASL_INIT,
                vec![
                    Value::Symbol(mechanism.clone()),
                    initial_response
                        .as_ref()
                        .map_or(Value::Null, |b| Value::Binary(b.clone())),
                    hostname
                        .as_ref()
                        .map_or(Value::Null, |h| Value::String(h.clone())),
                ],
            ),
            Self::Outcome { code } => {
                Value::described_list(DESC_SASL_OUTCOME, vec![Value::Ubyte(*code as u8)])
            }
        };
        let mut out = Vec::new();
        encode_value(&value, &mut out);
        out
    }

    /// Decodes a SASL frame body into a [`SaslFrame`].
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if the body is not a valid SASL performative.
    pub fn decode(body: &[u8]) -> Result<Self, AmqpError> {
        let (value, _) = decode_value(body)?;
        let Value::Described(desc, inner) = value else {
            return Err(AmqpError::InvalidPerformative(
                "SASL body is not described".to_owned(),
            ));
        };
        let fields = inner.as_list().ok_or_else(|| {
            AmqpError::InvalidPerformative("SASL performative body must be a list".to_owned())
        })?;
        match desc.as_ref() {
            Descriptor::Code(DESC_SASL_MECHANISMS) => {
                let mut mechs = Vec::new();
                if let Some(first) = fields.first() {
                    if let Some(list) = first.as_list() {
                        for item in list {
                            if let Some(s) = item.as_str() {
                                mechs.push(s.to_owned());
                            }
                        }
                    } else if let Some(s) = first.as_str() {
                        mechs.push(s.to_owned());
                    }
                }
                Ok(Self::Mechanisms(mechs))
            }
            Descriptor::Code(DESC_SASL_INIT) => {
                let mechanism = fields
                    .first()
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        AmqpError::InvalidPerformative("SaslInit missing mechanism".to_owned())
                    })?
                    .to_owned();
                let initial_response = fields.get(1).and_then(Value::as_bytes).map(<[u8]>::to_vec);
                let hostname = fields.get(2).and_then(Value::as_str).map(str::to_owned);
                Ok(Self::Init {
                    mechanism,
                    initial_response,
                    hostname,
                })
            }
            Descriptor::Code(DESC_SASL_OUTCOME) => {
                let code = match fields.first().and_then(Value::as_u8) {
                    Some(0) => SaslCode::Ok,
                    Some(1) => SaslCode::Auth,
                    _ => SaslCode::Sys,
                };
                Ok(Self::Outcome { code })
            }
            other => Err(AmqpError::InvalidPerformative(format!(
                "unsupported SASL descriptor {other:?}"
            ))),
        }
    }
}
