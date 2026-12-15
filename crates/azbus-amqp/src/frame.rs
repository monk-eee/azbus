//! AMQP 1.0 protocol headers and binary frame encoding/decoding.

use crate::error::{AmqpError, MAX_FRAME_SIZE};

/// Standard AMQP 1.0 transport protocol header (`AMQP\x00\x01\x00\x00`).
pub const PROTOCOL_AMQP: [u8; 8] = *b"AMQP\x00\x01\x00\x00";

/// AMQP 1.0 SASL security-layer protocol header (`AMQP\x03\x01\x00\x00`).
pub const PROTOCOL_SASL: [u8; 8] = *b"AMQP\x03\x01\x00\x00";

/// Recognized 8-byte AMQP protocol headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolHeader {
    Amqp,
    Sasl,
}

impl ProtocolHeader {
    /// Parses an 8-byte protocol header.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::InvalidProtocolHeader`] for unknown headers.
    pub fn parse(bytes: [u8; 8]) -> Result<Self, AmqpError> {
        if bytes == PROTOCOL_AMQP {
            Ok(Self::Amqp)
        } else if bytes == PROTOCOL_SASL {
            Ok(Self::Sasl)
        } else {
            Err(AmqpError::InvalidProtocolHeader(bytes))
        }
    }

    /// Returns the exact 8-byte wire representation.
    pub const fn as_bytes(self) -> [u8; 8] {
        match self {
            Self::Amqp => PROTOCOL_AMQP,
            Self::Sasl => PROTOCOL_SASL,
        }
    }
}

/// AMQP 1.0 frame type byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    Amqp = 0x00,
    Sasl = 0x01,
}

impl FrameType {
    fn from_byte(byte: u8) -> Result<Self, AmqpError> {
        match byte {
            0x00 => Ok(Self::Amqp),
            0x01 => Ok(Self::Sasl),
            _ => Err(AmqpError::InvalidFrameHeader("unknown frame type byte")),
        }
    }
}

/// Decoded AMQP 1.0 frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub frame_type: FrameType,
    pub channel: u16,
    pub body: Vec<u8>,
}

impl Frame {
    /// Creates a standard AMQP frame on `channel`.
    pub fn amqp(channel: u16, body: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::Amqp,
            channel,
            body,
        }
    }

    /// Creates a SASL frame (always channel 0).
    pub fn sasl(body: Vec<u8>) -> Self {
        Self {
            frame_type: FrameType::Sasl,
            channel: 0,
            body,
        }
    }

    /// Encodes the frame with an 8-byte header (`doff = 2`).
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::FrameTooLarge`] if the total frame exceeds [`MAX_FRAME_SIZE`].
    pub fn encode(&self) -> Result<Vec<u8>, AmqpError> {
        let total_usize = self
            .body
            .len()
            .checked_add(8)
            .ok_or(AmqpError::FrameTooLarge {
                size: u32::MAX,
                max: MAX_FRAME_SIZE,
            })?;
        let total = u32::try_from(total_usize).map_err(|_| AmqpError::FrameTooLarge {
            size: u32::MAX,
            max: MAX_FRAME_SIZE,
        })?;
        if total > MAX_FRAME_SIZE {
            return Err(AmqpError::FrameTooLarge {
                size: total,
                max: MAX_FRAME_SIZE,
            });
        }
        let mut out = Vec::with_capacity(total_usize);
        out.extend_from_slice(&total.to_be_bytes());
        out.push(2); // doff = 2 (8 bytes)
        out.push(self.frame_type as u8);
        out.extend_from_slice(&self.channel.to_be_bytes());
        out.extend_from_slice(&self.body);
        Ok(out)
    }

    /// Decodes a complete frame from its 8-byte header and remaining `payload` (`size - 8` bytes).
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if the frame header is invalid or exceeds `max_frame_size`.
    pub fn decode_parts(
        header: [u8; 8],
        payload: &[u8],
        max_frame_size: u32,
    ) -> Result<Self, AmqpError> {
        let size = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let limit = max_frame_size.min(MAX_FRAME_SIZE);
        if size < 8 {
            return Err(AmqpError::InvalidFrameHeader("frame size < 8"));
        }
        if size > limit {
            return Err(AmqpError::FrameTooLarge { size, max: limit });
        }
        let doff_bytes = usize::from(header[4]) * 4;
        if doff_bytes < 8 || doff_bytes > size as usize {
            return Err(AmqpError::InvalidFrameHeader("invalid data offset (doff)"));
        }
        let frame_type = FrameType::from_byte(header[5])?;
        let channel = u16::from_be_bytes([header[6], header[7]]);
        let expected_payload_len = (size as usize) - 8;
        if payload.len() != expected_payload_len {
            return Err(AmqpError::Truncated);
        }
        let ext_len = doff_bytes - 8;
        let body = payload.get(ext_len..).ok_or(AmqpError::Truncated)?.to_vec();
        Ok(Self {
            frame_type,
            channel,
            body,
        })
    }

    /// Extracts and validates the total frame size from an 8-byte frame header.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError`] if `size < 8` or `size > max_frame_size`.
    pub fn validate_header_size(header: [u8; 8], max_frame_size: u32) -> Result<usize, AmqpError> {
        let size = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let limit = max_frame_size.min(MAX_FRAME_SIZE);
        if size < 8 {
            return Err(AmqpError::InvalidFrameHeader("frame size < 8"));
        }
        if size > limit {
            return Err(AmqpError::FrameTooLarge { size, max: limit });
        }
        Ok(size as usize)
    }
}
