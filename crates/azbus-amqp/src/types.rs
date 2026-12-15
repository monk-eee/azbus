//! OASIS AMQP 1.0 Part 1 type system encoder and bounded decoder.

use crate::error::{AmqpError, MAX_COLLECTION_ITEMS, MAX_NESTING_DEPTH};

/// Descriptor identifying a described AMQP value (numeric code or symbolic name).
#[derive(Debug, Clone, PartialEq)]
pub enum Descriptor {
    Code(u64),
    Name(String),
}

/// Core AMQP 1.0 value representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Ubyte(u8),
    Ushort(u16),
    Uint(u32),
    Ulong(u64),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Char(u32),
    Timestamp(i64),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
    String(String),
    Symbol(String),
    List(Vec<Value>),
    Map(Vec<(Value, Value)>),
    /// Homogeneous AMQP array (e.g., symbol arrays in `SaslMechanisms`).
    Array(Vec<Value>),
    Described(Box<Descriptor>, Box<Value>),
}

impl Value {
    /// Returns a described numeric-code value wrapping a list.
    pub fn described_list(code: u64, fields: Vec<Value>) -> Self {
        Self::Described(
            Box::new(Descriptor::Code(code)),
            Box::new(Self::List(fields)),
        )
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) | Self::Symbol(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn as_u8(&self) -> Option<u8> {
        match self {
            Self::Ubyte(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_u16(&self) -> Option<u16> {
        match self {
            Self::Ushort(v) => Some(*v),
            Self::Ubyte(v) => Some(u16::from(*v)),
            _ => None,
        }
    }

    pub fn as_u32(&self) -> Option<u32> {
        match self {
            Self::Uint(v) => Some(*v),
            Self::Ushort(v) => Some(u32::from(*v)),
            Self::Ubyte(v) => Some(u32::from(*v)),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Ulong(v) => Some(*v),
            Self::Uint(v) => Some(u64::from(*v)),
            Self::Ushort(v) => Some(u64::from(*v)),
            Self::Ubyte(v) => Some(u64::from(*v)),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Long(v) | Self::Timestamp(v) => Some(*v),
            Self::Int(v) => Some(i64::from(*v)),
            Self::Short(v) => Some(i64::from(*v)),
            Self::Byte(v) => Some(i64::from(*v)),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Binary(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Self::List(items) | Self::Array(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&[(Value, Value)]> {
        match self {
            Self::Map(entries) => Some(entries.as_slice()),
            _ => None,
        }
    }
}

/// Encodes `value` into `out` using canonical compact AMQP 1.0 format codes.
pub fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(0x40),
        Value::Bool(true) => out.push(0x41),
        Value::Bool(false) => out.push(0x42),
        Value::Ubyte(v) => {
            out.push(0x50);
            out.push(*v);
        }
        Value::Ushort(v) => {
            out.push(0x60);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Uint(0) => out.push(0x43),
        Value::Uint(v) if *v <= u32::from(u8::MAX) => {
            out.push(0x52);
            out.push(*v as u8);
        }
        Value::Uint(v) => {
            out.push(0x70);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Ulong(0) => out.push(0x44),
        Value::Ulong(v) if *v <= u64::from(u8::MAX) => {
            out.push(0x53);
            out.push(*v as u8);
        }
        Value::Ulong(v) => {
            out.push(0x80);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Byte(v) => {
            out.push(0x51);
            out.push(*v as u8);
        }
        Value::Short(v) => {
            out.push(0x61);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Int(v) if i8::try_from(*v).is_ok() => {
            out.push(0x54);
            out.push(*v as i8 as u8);
        }
        Value::Int(v) => {
            out.push(0x71);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Long(v) if i8::try_from(*v).is_ok() => {
            out.push(0x55);
            out.push(*v as i8 as u8);
        }
        Value::Long(v) => {
            out.push(0x81);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Float(v) => {
            out.push(0x72);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Double(v) => {
            out.push(0x82);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Char(v) => {
            out.push(0x73);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Timestamp(ms) => {
            out.push(0x83);
            out.extend_from_slice(&ms.to_be_bytes());
        }
        Value::Uuid(bytes) => {
            out.push(0x98);
            out.extend_from_slice(bytes);
        }
        Value::Binary(bytes) => encode_variable(0xa0, 0xb0, bytes, out),
        Value::String(text) => encode_variable(0xa1, 0xb1, text.as_bytes(), out),
        Value::Symbol(sym) => encode_variable(0xa3, 0xb3, sym.as_bytes(), out),
        Value::List(items) => {
            if items.is_empty() {
                out.push(0x45);
                return;
            }
            let mut body = Vec::new();
            for item in items {
                encode_value(item, &mut body);
            }
            encode_compound(0xc0, 0xd0, items.len(), &body, out);
        }
        Value::Map(entries) => {
            let mut body = Vec::new();
            for (k, v) in entries {
                encode_value(k, &mut body);
                encode_value(v, &mut body);
            }
            encode_compound(0xc1, 0xd1, entries.len().saturating_mul(2), &body, out);
        }
        Value::Array(items) => encode_array(items, out),
        Value::Described(desc, inner) => {
            out.push(0x00);
            match desc.as_ref() {
                Descriptor::Code(code) => encode_value(&Value::Ulong(*code), out),
                Descriptor::Name(name) => encode_value(&Value::Symbol(name.clone()), out),
            }
            encode_value(inner, out);
        }
    }
}

fn encode_variable(code8: u8, code32: u8, bytes: &[u8], out: &mut Vec<u8>) {
    if let Ok(len) = u8::try_from(bytes.len()) {
        out.push(code8);
        out.push(len);
    } else {
        out.push(code32);
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

fn encode_compound(code8: u8, code32: u8, count: usize, body: &[u8], out: &mut Vec<u8>) {
    let size8 = body.len().checked_add(1);
    if let (Some(sz), Ok(cnt)) = (
        size8.and_then(|s| u8::try_from(s).ok()),
        u8::try_from(count),
    ) {
        out.push(code8);
        out.push(sz);
        out.push(cnt);
    } else {
        out.push(code32);
        let size32 = u32::try_from(body.len().saturating_add(4)).unwrap_or(u32::MAX);
        let count32 = u32::try_from(count).unwrap_or(u32::MAX);
        out.extend_from_slice(&size32.to_be_bytes());
        out.extend_from_slice(&count32.to_be_bytes());
    }
    out.extend_from_slice(body);
}

fn encode_array(items: &[Value], out: &mut Vec<u8>) {
    if items.is_empty() {
        // Empty symbol array: array8, size=2 (count + ctor), count=0, ctor=sym8 (0xa3).
        out.extend_from_slice(&[0xe0, 2, 0, 0xa3]);
        return;
    }
    // Encode homogeneous arrays of Symbols, Strings, Uuids, or Uints using their exact element constructor.
    if items.iter().all(|v| matches!(v, Value::Symbol(_))) {
        let mut body = vec![0xb3];
        for item in items {
            if let Value::Symbol(s) = item {
                let len = u32::try_from(s.len()).unwrap_or(u32::MAX);
                body.extend_from_slice(&len.to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    if items.iter().all(|v| matches!(v, Value::String(_))) {
        let mut body = vec![0xb1];
        for item in items {
            if let Value::String(s) = item {
                let len = u32::try_from(s.len()).unwrap_or(u32::MAX);
                body.extend_from_slice(&len.to_be_bytes());
                body.extend_from_slice(s.as_bytes());
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    if items.iter().all(|v| matches!(v, Value::Uuid(_))) {
        let mut body = vec![0x98];
        for item in items {
            if let Value::Uuid(u) = item {
                body.extend_from_slice(u);
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    if items.iter().all(|v| matches!(v, Value::Timestamp(_))) {
        let mut body = vec![0x83];
        for item in items {
            if let Value::Timestamp(ts) = item {
                body.extend_from_slice(&ts.to_be_bytes());
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    if items.iter().all(|v| matches!(v, Value::Long(_))) {
        let mut body = vec![0x81];
        for item in items {
            if let Value::Long(n) = item {
                body.extend_from_slice(&n.to_be_bytes());
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    if items.iter().all(|v| matches!(v, Value::Uint(_))) {
        let mut body = vec![0x70];
        for item in items {
            if let Value::Uint(n) = item {
                body.extend_from_slice(&n.to_be_bytes());
            }
        }
        encode_compound(0xe0, 0xf0, items.len(), &body, out);
        return;
    }
    // Fallback for mixed items: encode as list.
    encode_value(&Value::List(items.to_vec()), out);
}

/// Decodes one AMQP 1.0 value from `input`, returning `(value, remaining_slice)`.
///
/// # Errors
///
/// Returns [`AmqpError`] on truncated input, unsupported format code, invalid UTF-8,
/// or exceeded recursion/collection bounds.
pub fn decode_value(input: &[u8]) -> Result<(Value, &[u8]), AmqpError> {
    let mut cursor = Cursor::new(input);
    let value = cursor.read_value(0)?;
    Ok((value, cursor.remaining()))
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    const fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> &'a [u8] {
        &self.data[self.pos..]
    }

    fn read_u8(&mut self) -> Result<u8, AmqpError> {
        let byte = *self.data.get(self.pos).ok_or(AmqpError::Truncated)?;
        self.pos += 1;
        Ok(byte)
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], AmqpError> {
        let end = self.pos.checked_add(len).ok_or(AmqpError::Truncated)?;
        let slice = self.data.get(self.pos..end).ok_or(AmqpError::Truncated)?;
        self.pos = end;
        Ok(slice)
    }

    fn read_u16(&mut self) -> Result<u16, AmqpError> {
        let b = self.read_exact(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, AmqpError> {
        let b = self.read_exact(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, AmqpError> {
        let b = self.read_exact(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_value(&mut self, depth: usize) -> Result<Value, AmqpError> {
        if depth >= MAX_NESTING_DEPTH {
            return Err(AmqpError::DepthLimitExceeded);
        }
        let code = self.read_u8()?;
        self.read_value_with_code(code, depth)
    }

    fn read_value_with_code(&mut self, code: u8, depth: usize) -> Result<Value, AmqpError> {
        if depth >= MAX_NESTING_DEPTH {
            return Err(AmqpError::DepthLimitExceeded);
        }
        match code {
            0x00 => {
                let desc_val = self.read_value(depth + 1)?;
                let descriptor = match desc_val {
                    Value::Ulong(c) => Descriptor::Code(c),
                    Value::Uint(c) => Descriptor::Code(u64::from(c)),
                    Value::Ubyte(c) => Descriptor::Code(u64::from(c)),
                    Value::Symbol(s) | Value::String(s) => Descriptor::Name(s),
                    _ => {
                        return Err(AmqpError::InvalidPerformative(
                            "descriptor must be ulong or symbol".to_owned(),
                        ));
                    }
                };
                let inner = self.read_value(depth + 1)?;
                Ok(Value::Described(Box::new(descriptor), Box::new(inner)))
            }
            0x40 => Ok(Value::Null),
            0x41 => Ok(Value::Bool(true)),
            0x42 => Ok(Value::Bool(false)),
            0x56 => Ok(Value::Bool(self.read_u8()? != 0)),
            0x43 => Ok(Value::Uint(0)),
            0x44 => Ok(Value::Ulong(0)),
            0x45 => Ok(Value::List(Vec::new())),
            0x50 => Ok(Value::Ubyte(self.read_u8()?)),
            0x51 => Ok(Value::Byte(self.read_u8()? as i8)),
            0x52 => Ok(Value::Uint(u32::from(self.read_u8()?))),
            0x53 => Ok(Value::Ulong(u64::from(self.read_u8()?))),
            0x54 => Ok(Value::Int(i32::from(self.read_u8()? as i8))),
            0x55 => Ok(Value::Long(i64::from(self.read_u8()? as i8))),
            0x60 => Ok(Value::Ushort(self.read_u16()?)),
            0x61 => Ok(Value::Short(self.read_u16()? as i16)),
            0x70 => Ok(Value::Uint(self.read_u32()?)),
            0x71 => Ok(Value::Int(self.read_u32()? as i32)),
            0x72 => Ok(Value::Float(f32::from_bits(self.read_u32()?))),
            0x73 => Ok(Value::Char(self.read_u32()?)),
            0x80 => Ok(Value::Ulong(self.read_u64()?)),
            0x81 => Ok(Value::Long(self.read_u64()? as i64)),
            0x82 => Ok(Value::Double(f64::from_bits(self.read_u64()?))),
            0x83 => Ok(Value::Timestamp(self.read_u64()? as i64)),
            0x98 => {
                let slice = self.read_exact(16)?;
                let mut arr = [0u8; 16];
                arr.copy_from_slice(slice);
                Ok(Value::Uuid(arr))
            }
            0xa0 => {
                let len = usize::from(self.read_u8()?);
                Ok(Value::Binary(self.read_exact(len)?.to_vec()))
            }
            0xb0 => {
                let len = usize::try_from(self.read_u32()?).map_err(|_| AmqpError::Truncated)?;
                Ok(Value::Binary(self.read_exact(len)?.to_vec()))
            }
            0xa1 => {
                let len = usize::from(self.read_u8()?);
                let text = std::str::from_utf8(self.read_exact(len)?)
                    .map_err(|_| AmqpError::InvalidUtf8)?;
                Ok(Value::String(text.to_owned()))
            }
            0xb1 => {
                let len = usize::try_from(self.read_u32()?).map_err(|_| AmqpError::Truncated)?;
                let text = std::str::from_utf8(self.read_exact(len)?)
                    .map_err(|_| AmqpError::InvalidUtf8)?;
                Ok(Value::String(text.to_owned()))
            }
            0xa3 => {
                let len = usize::from(self.read_u8()?);
                let sym = std::str::from_utf8(self.read_exact(len)?)
                    .map_err(|_| AmqpError::InvalidUtf8)?;
                Ok(Value::Symbol(sym.to_owned()))
            }
            0xb3 => {
                let len = usize::try_from(self.read_u32()?).map_err(|_| AmqpError::Truncated)?;
                let sym = std::str::from_utf8(self.read_exact(len)?)
                    .map_err(|_| AmqpError::InvalidUtf8)?;
                Ok(Value::Symbol(sym.to_owned()))
            }
            0xc0 => self.read_list(true, depth + 1),
            0xd0 => self.read_list(false, depth + 1),
            0xc1 => self.read_map(true, depth + 1),
            0xd1 => self.read_map(false, depth + 1),
            0xe0 => self.read_array(true, depth + 1),
            0xf0 => self.read_array(false, depth + 1),
            other => Err(AmqpError::UnsupportedFormatCode(other)),
        }
    }

    fn read_compound_header(&mut self, small: bool) -> Result<(usize, usize), AmqpError> {
        let (size, count, count_bytes) = if small {
            let size = usize::from(self.read_u8()?);
            let count = usize::from(self.read_u8()?);
            (size, count, 1usize)
        } else {
            let size = usize::try_from(self.read_u32()?).map_err(|_| AmqpError::Truncated)?;
            let count = usize::try_from(self.read_u32()?).map_err(|_| AmqpError::Truncated)?;
            (size, count, 4usize)
        };
        let body_len = size.checked_sub(count_bytes).ok_or(AmqpError::Truncated)?;
        if count > MAX_COLLECTION_ITEMS {
            return Err(AmqpError::CollectionTooLarge {
                count,
                max: MAX_COLLECTION_ITEMS,
            });
        }
        Ok((body_len, count))
    }

    fn read_list(&mut self, small: bool, depth: usize) -> Result<Value, AmqpError> {
        let (body_len, count) = self.read_compound_header(small)?;
        let slice = self.read_exact(body_len)?;
        let mut inner = Cursor::new(slice);
        let mut items = Vec::with_capacity(count);
        for _ in 0..count {
            items.push(inner.read_value(depth)?);
        }
        Ok(Value::List(items))
    }

    fn read_map(&mut self, small: bool, depth: usize) -> Result<Value, AmqpError> {
        let (body_len, count) = self.read_compound_header(small)?;
        if count % 2 != 0 {
            return Err(AmqpError::InvalidMapLength(count));
        }
        let slice = self.read_exact(body_len)?;
        let mut inner = Cursor::new(slice);
        let pairs = count / 2;
        let mut entries = Vec::with_capacity(pairs);
        for _ in 0..pairs {
            let k = inner.read_value(depth)?;
            let v = inner.read_value(depth)?;
            entries.push((k, v));
        }
        Ok(Value::Map(entries))
    }

    fn read_array(&mut self, small: bool, depth: usize) -> Result<Value, AmqpError> {
        let (body_len, count) = self.read_compound_header(small)?;
        let slice = self.read_exact(body_len)?;
        let mut inner = Cursor::new(slice);
        let elem_code = inner.read_u8()?;
        let mut items = Vec::with_capacity(count);
        if elem_code == 0x00 {
            let desc_val = inner.read_value(depth)?;
            let descriptor = match desc_val {
                Value::Ulong(c) => Descriptor::Code(c),
                Value::Uint(c) => Descriptor::Code(u64::from(c)),
                Value::Symbol(s) | Value::String(s) => Descriptor::Name(s),
                _ => {
                    return Err(AmqpError::InvalidPerformative(
                        "array descriptor must be ulong or symbol".to_owned(),
                    ));
                }
            };
            let inner_code = inner.read_u8()?;
            for _ in 0..count {
                let item = inner.read_value_with_code(inner_code, depth + 1)?;
                items.push(Value::Described(
                    Box::new(descriptor.clone()),
                    Box::new(item),
                ));
            }
        } else {
            for _ in 0..count {
                items.push(inner.read_value_with_code(elem_code, depth)?);
            }
        }
        Ok(Value::Array(items))
    }
}
