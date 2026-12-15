//! Bounded AMQP 1.0 codec and framing errors.

use std::fmt;

/// Maximum accepted AMQP frame size (1 MiB, bounded to prevent OOM).
pub const MAX_FRAME_SIZE: u32 = 1024 * 1024;

/// Maximum compound/described value recursion depth.
pub const MAX_NESTING_DEPTH: usize = 32;

/// Maximum number of elements allowed in a single list, map, or array.
pub const MAX_COLLECTION_ITEMS: usize = 4096;

/// Errors produced while decoding or validating AMQP 1.0 wire data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AmqpError {
    Truncated,
    InvalidProtocolHeader([u8; 8]),
    InvalidFrameHeader(&'static str),
    FrameTooLarge { size: u32, max: u32 },
    UnsupportedFormatCode(u8),
    DepthLimitExceeded,
    CollectionTooLarge { count: usize, max: usize },
    InvalidUtf8,
    InvalidMapLength(usize),
    InvalidPerformative(String),
}

impl fmt::Display for AmqpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("unexpected end of AMQP wire buffer"),
            Self::InvalidProtocolHeader(hdr) => {
                write!(f, "invalid AMQP protocol header: {hdr:?}")
            }
            Self::InvalidFrameHeader(reason) => write!(f, "invalid AMQP frame header: {reason}"),
            Self::FrameTooLarge { size, max } => {
                write!(f, "AMQP frame size {size} exceeds maximum {max}")
            }
            Self::UnsupportedFormatCode(code) => {
                write!(f, "unsupported AMQP format code 0x{code:02x}")
            }
            Self::DepthLimitExceeded => f.write_str("AMQP value nesting depth limit exceeded"),
            Self::CollectionTooLarge { count, max } => {
                write!(f, "AMQP collection size {count} exceeds maximum {max}")
            }
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in AMQP string or symbol"),
            Self::InvalidMapLength(count) => {
                write!(f, "AMQP map has odd element count {count}")
            }
            Self::InvalidPerformative(reason) => write!(f, "invalid AMQP performative: {reason}"),
        }
    }
}

impl std::error::Error for AmqpError {}
