//! Sans-I/O pure-Rust, zero-`unsafe` AMQP 1.0 codec and Azure Service Bus wire helpers.

pub mod error;
pub mod frame;
pub mod message;
pub mod performative;
pub mod sasl;
pub mod types;

pub use error::{AmqpError, MAX_COLLECTION_ITEMS, MAX_FRAME_SIZE, MAX_NESTING_DEPTH};
pub use frame::{Frame, FrameType, PROTOCOL_AMQP, PROTOCOL_SASL, ProtocolHeader};
pub use message::{
    AmqpMessage, CbsRequest, MessageBody, MessageHeader, MessageProperties,
    SERVICE_BUS_BATCH_MESSAGE_FORMAT,
};
pub use performative::{
    Attach, Begin, DeliveryState, Detach, Disposition, ErrorCondition, Flow, Open, Performative,
    Role, Terminus, TransactionCommand, Transfer,
};
pub use sasl::{SaslCode, SaslFrame};
pub use types::{Descriptor, Value, decode_value, encode_value};
