//! Validated Azure Service Bus domain types, entities, brokered messages, and errors.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Maximum Azure Service Bus entity path length.
pub const MAX_ENTITY_NAME_LEN: usize = 260;

/// Default message lock duration (60 seconds).
pub const DEFAULT_LOCK_DURATION_MS: u64 = 60_000;

/// Default maximum delivery count before automatic dead-lettering.
pub const DEFAULT_MAX_DELIVERY_COUNT: u32 = 10;

/// Default message time-to-live (14 days).
pub const DEFAULT_MESSAGE_TTL_MS: u64 = 14 * 24 * 60 * 60 * 1_000;

/// Default duplicate detection history window (10 minutes).
pub const DEFAULT_DEDUP_WINDOW_MS: u64 = 10 * 60 * 1_000;

/// Default maximum entity size in megabytes (1 GiB).
pub const DEFAULT_MAX_SIZE_MB: u64 = 1024;

/// A validated Service Bus queue or topic path segment(s).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityName(String);

impl EntityName {
    /// Parses and validates an entity name (normalized to lowercase for lookups while preserving syntax rules).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::InvalidEntityName`] if the name is empty, too long,
    /// has empty path segments, or contains invalid characters.
    pub fn parse(raw: &str) -> Result<Self, ServiceBusError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.len() > MAX_ENTITY_NAME_LEN {
            return Err(ServiceBusError::InvalidEntityName(raw.to_owned()));
        }
        if trimmed.starts_with('/') || trimmed.ends_with('/') || trimmed.contains("//") {
            return Err(ServiceBusError::InvalidEntityName(raw.to_owned()));
        }
        let valid_chars = trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b'/'));
        if !valid_chars {
            return Err(ServiceBusError::InvalidEntityName(raw.to_owned()));
        }
        Ok(Self(trimmed.to_ascii_lowercase()))
    }

    /// Returns the normalized entity name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EntityName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Service Bus sub-queue qualifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SubQueue {
    /// Active entity queue.
    Main,
    /// `$deadletterqueue` sub-queue.
    DeadLetter,
    /// `$transferdeadletterqueue` sub-queue.
    TransferDeadLetter,
}

impl SubQueue {
    /// Returns the canonical persistence tag for this sub-queue.
    pub const fn as_tag(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::DeadLetter => "dlq",
            Self::TransferDeadLetter => "transfer_dlq",
        }
    }

    /// Parses a persistence tag back to a [`SubQueue`].
    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "main" => Some(Self::Main),
            "dlq" => Some(Self::DeadLetter),
            "transfer_dlq" => Some(Self::TransferDeadLetter),
            _ => None,
        }
    }
}

/// Parsed AMQP link address target inside a Service Bus namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntityTarget {
    /// Claims-Based Security link (`$cbs`).
    Cbs,
    /// Entity-scoped or namespace-scoped `$management` node.
    Management {
        entity: Option<EntityName>,
        sub_queue: SubQueue,
    },
    /// Queue (or topic) main or dead-letter address.
    Queue {
        name: EntityName,
        sub_queue: SubQueue,
    },
    /// Topic subscription main or dead-letter address.
    Subscription {
        topic: EntityName,
        subscription: EntityName,
        sub_queue: SubQueue,
    },
}

impl EntityTarget {
    /// Parses an AMQP Source/Target address string into a structured [`EntityTarget`].
    ///
    /// Handles optional leading `/` and Service Bus suffixes (`$cbs`, `$management`,
    /// `/$deadletterqueue`, `/$transferdeadletterqueue`, `/subscriptions/<name>`).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::InvalidEntityName`] if the address cannot be parsed.
    pub fn parse_amqp_address(address: &str) -> Result<Self, ServiceBusError> {
        let stripped = strip_amqp_uri_authority(address.trim());
        let clean = stripped.trim_start_matches('/');
        if clean.eq_ignore_ascii_case("$cbs") {
            return Ok(Self::Cbs);
        }
        if clean.eq_ignore_ascii_case("$management") {
            return Ok(Self::Management {
                entity: None,
                sub_queue: SubQueue::Main,
            });
        }
        if let Some(prefix) = strip_suffix_ignore_case(clean, "/$management") {
            let (entity_raw, sub_queue) =
                if let Some(inner) = strip_suffix_ignore_case(prefix, "/$deadletterqueue") {
                    (inner, SubQueue::DeadLetter)
                } else if let Some(inner) =
                    strip_suffix_ignore_case(prefix, "/$transferdeadletterqueue")
                {
                    (inner, SubQueue::TransferDeadLetter)
                } else {
                    (prefix, SubQueue::Main)
                };
            let entity = if let Some((topic_raw, sub_raw)) =
                split_once_ignore_case(entity_raw, "/subscriptions/")
            {
                let topic = EntityName::parse(topic_raw)?;
                let sub = EntityName::parse(sub_raw)?;
                subscription_storage_path(&topic, &sub)
            } else {
                EntityName::parse(entity_raw)?
            };
            return Ok(Self::Management {
                entity: Some(entity),
                sub_queue,
            });
        }
        let (base, sub_queue) = if let Some(prefix) =
            strip_suffix_ignore_case(clean, "/$deadletterqueue")
        {
            (prefix, SubQueue::DeadLetter)
        } else if let Some(prefix) = strip_suffix_ignore_case(clean, "/$transferdeadletterqueue") {
            (prefix, SubQueue::TransferDeadLetter)
        } else {
            (clean, SubQueue::Main)
        };

        if let Some((topic_raw, sub_raw)) = split_once_ignore_case(base, "/subscriptions/") {
            return Ok(Self::Subscription {
                topic: EntityName::parse(topic_raw)?,
                subscription: EntityName::parse(sub_raw)?,
                sub_queue,
            });
        }

        Ok(Self::Queue {
            name: EntityName::parse(base)?,
            sub_queue,
        })
    }
}

fn strip_amqp_uri_authority(address: &str) -> &str {
    for prefix in ["amqps://", "amqp://", "sb://"] {
        if address.len() > prefix.len()
            && address.is_char_boundary(prefix.len())
            && address[..prefix.len()].eq_ignore_ascii_case(prefix)
        {
            let rest = &address[prefix.len()..];
            if let Some((_, path)) = rest.split_once('/') {
                return path;
            }
            return "";
        }
    }
    address
}

fn strip_suffix_ignore_case<'a>(value: &'a str, suffix: &str) -> Option<&'a str> {
    if value.len() < suffix.len() {
        return None;
    }
    let split = value.len() - suffix.len();
    if value.is_char_boundary(split) && value[split..].eq_ignore_ascii_case(suffix) {
        Some(&value[..split])
    } else {
        None
    }
}

fn split_once_ignore_case<'a>(value: &'a str, needle: &str) -> Option<(&'a str, &'a str)> {
    let lower = value.to_ascii_lowercase();
    let needle_lower = needle.to_ascii_lowercase();
    let idx = lower.find(&needle_lower)?;
    Some((&value[..idx], &value[idx + needle.len()..]))
}

/// 16-byte AMQP delivery-tag / Service Bus lock token (UUID layout).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LockToken(pub [u8; 16]);

impl LockToken {
    /// Returns the raw 16-byte representation used as an AMQP delivery tag.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Formats the token as a lowercase hyphenated UUID string.
    pub fn to_uuid_string(&self) -> String {
        let b = self.0;
        format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0],
            b[1],
            b[2],
            b[3],
            b[4],
            b[5],
            b[6],
            b[7],
            b[8],
            b[9],
            b[10],
            b[11],
            b[12],
            b[13],
            b[14],
            b[15]
        )
    }

    /// Parses a hyphenated or bare 32-hex-character UUID string into a [`LockToken`].
    pub fn from_uuid_string(raw: &str) -> Option<Self> {
        let hex: String = raw
            .trim()
            .trim_matches(|c| c == '{' || c == '}')
            .chars()
            .filter(|c| *c != '-')
            .collect();
        if hex.len() != 32 {
            return None;
        }
        let mut bytes = [0u8; 16];
        for (idx, chunk) in hex.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let s = std::str::from_utf8(chunk).ok()?;
            bytes[idx] = u8::from_str_radix(s, 16).ok()?;
        }
        Some(Self(bytes))
    }
}

impl fmt::Display for LockToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_uuid_string())
    }
}

/// Monotonically increasing 64-bit Service Bus message sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SequenceNumber(pub i64);

/// Receive settlement mode requested by an AMQP receiver link or REST caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiveMode {
    /// Deliver with an exclusive lock until settled or expired.
    PeekLock,
    /// Remove from the queue immediately upon delivery.
    ReceiveAndDelete,
}

/// Canonical internal `entity_path` key for a topic subscription in SQLite.
pub fn subscription_storage_path(topic: &EntityName, subscription: &EntityName) -> EntityName {
    EntityName(format!(
        "{}/subscriptions/{}",
        topic.as_str(),
        subscription.as_str()
    ))
}

/// Topic configuration metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfig {
    pub name: EntityName,
    pub default_ttl_ms: u64,
    pub requires_duplicate_detection: bool,
    pub dedup_window_ms: u64,
    pub max_size_mb: u64,
    pub auto_delete_on_idle_ms: Option<u64>,
}

impl TopicConfig {
    pub fn new(name: EntityName) -> Self {
        Self {
            name,
            default_ttl_ms: DEFAULT_MESSAGE_TTL_MS,
            requires_duplicate_detection: false,
            dedup_window_ms: DEFAULT_DEDUP_WINDOW_MS,
            max_size_mb: DEFAULT_MAX_SIZE_MB,
            auto_delete_on_idle_ms: None,
        }
    }
}

/// Subscription configuration metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionConfig {
    pub topic: EntityName,
    pub name: EntityName,
    pub lock_duration_ms: u64,
    pub max_delivery_count: u32,
    pub default_ttl_ms: u64,
    pub dead_letter_on_expiration: bool,
    pub dead_letter_on_filter_exception: bool,
    pub requires_session: bool,
    pub forward_to: Option<EntityName>,
    pub forward_dead_lettered_messages_to: Option<EntityName>,
    pub auto_delete_on_idle_ms: Option<u64>,
}

impl SubscriptionConfig {
    pub fn new(topic: EntityName, name: EntityName) -> Self {
        Self {
            topic,
            name,
            lock_duration_ms: DEFAULT_LOCK_DURATION_MS,
            max_delivery_count: DEFAULT_MAX_DELIVERY_COUNT,
            default_ttl_ms: DEFAULT_MESSAGE_TTL_MS,
            dead_letter_on_expiration: false,
            dead_letter_on_filter_exception: true,
            requires_session: false,
            forward_to: None,
            forward_dead_lettered_messages_to: None,
            auto_delete_on_idle_ms: None,
        }
    }

    pub fn storage_path(&self) -> EntityName {
        subscription_storage_path(&self.topic, &self.name)
    }
}

/// Serializable subscription rule filter specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuleFilterSpec {
    True,
    False,
    Sql { expression: String },
    Correlation(CorrelationFilterSpec),
}

/// Serializable exact-match correlation filter specification.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct CorrelationFilterSpec {
    pub content_type: Option<String>,
    pub correlation_id: Option<String>,
    pub message_id: Option<String>,
    pub reply_to: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub session_id: Option<String>,
    pub subject: Option<String>,
    pub to: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, PropertyValue>,
}

/// Subscription rule definition (name + filter + optional SQL action).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleConfig {
    pub name: String,
    pub filter: RuleFilterSpec,
    pub action_sql: Option<String>,
}

impl RuleConfig {
    /// Default catch-all `$Default` rule (`1=1`).
    pub fn default_rule() -> Self {
        Self {
            name: "$Default".to_owned(),
            filter: RuleFilterSpec::True,
            action_sql: None,
        }
    }
}

/// Queue configuration metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConfig {
    pub name: EntityName,
    pub lock_duration_ms: u64,
    pub max_delivery_count: u32,
    pub default_ttl_ms: u64,
    pub dead_letter_on_expiration: bool,
    pub requires_session: bool,
    pub requires_duplicate_detection: bool,
    pub dedup_window_ms: u64,
    pub forward_to: Option<EntityName>,
    pub forward_dead_lettered_messages_to: Option<EntityName>,
    pub max_size_mb: u64,
    pub auto_delete_on_idle_ms: Option<u64>,
}

impl QueueConfig {
    /// Creates a queue configuration with Azure Service Bus defaults.
    pub fn new(name: EntityName) -> Self {
        Self {
            name,
            lock_duration_ms: DEFAULT_LOCK_DURATION_MS,
            max_delivery_count: DEFAULT_MAX_DELIVERY_COUNT,
            default_ttl_ms: DEFAULT_MESSAGE_TTL_MS,
            dead_letter_on_expiration: false,
            requires_session: false,
            requires_duplicate_detection: false,
            dedup_window_ms: DEFAULT_DEDUP_WINDOW_MS,
            forward_to: None,
            forward_dead_lettered_messages_to: None,
            max_size_mb: DEFAULT_MAX_SIZE_MB,
            auto_delete_on_idle_ms: None,
        }
    }
}

/// Typed user/application property value stored on a Service Bus message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PropertyValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    TimestampMs(i64),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
}

/// Unsaved inbound message ready to be enqueued.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NewMessage {
    pub message_id: Option<String>,
    pub correlation_id: Option<String>,
    pub session_id: Option<String>,
    pub partition_key: Option<String>,
    pub content_type: Option<String>,
    pub subject: Option<String>,
    pub to: Option<String>,
    pub reply_to: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub ttl_ms: Option<u64>,
    pub scheduled_enqueue_ms: Option<i64>,
    pub application_properties: BTreeMap<String, PropertyValue>,
    pub body: Vec<u8>,
    /// Set by the store once it holds a large `body` itself. Leave it `None`.
    pub large_body: Option<LargeBody>,
}

/// A message body that is already in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LargeBody {
    pub(crate) id: i64,
    pub(crate) size: usize,
}

impl NewMessage {
    pub(crate) fn body_size(&self) -> usize {
        self.large_body.map_or(self.body.len(), |large| large.size)
    }
}

/// Persisted brokered message returned from the store.
#[derive(Debug, Clone, PartialEq)]
pub struct BrokerMessage {
    pub sequence_number: SequenceNumber,
    pub sub_queue: SubQueue,
    pub lock_token: Option<LockToken>,
    pub locked_until_ms: Option<i64>,
    pub delivery_count: u32,
    pub enqueued_at_ms: i64,
    pub expires_at_ms: i64,
    pub scheduled_enqueue_ms: Option<i64>,
    pub message_id: Option<String>,
    pub correlation_id: Option<String>,
    pub session_id: Option<String>,
    pub partition_key: Option<String>,
    pub content_type: Option<String>,
    pub subject: Option<String>,
    pub to: Option<String>,
    pub reply_to: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub application_properties: BTreeMap<String, PropertyValue>,
    pub body: Vec<u8>,
    pub dead_letter_reason: Option<String>,
    pub dead_letter_description: Option<String>,
}

/// Structured Azure Service Bus domain error with AMQP error condition mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceBusError {
    InvalidEntityName(String),
    EntityNotFound(String),
    EntityAlreadyExists(String),
    MessageNotFound(SequenceNumber),
    MessageLockLost(String),
    SessionCannotBeLocked(String),
    SessionLockLost(String),
    QuotaExceeded(String),
    Unauthorized(String),
    InvalidArgument(String),
    Storage(String),
}

impl ServiceBusError {
    /// Returns the canonical AMQP 1.0 / Service Bus error condition symbol.
    pub const fn amqp_condition(&self) -> &'static str {
        match self {
            Self::InvalidEntityName(_) | Self::InvalidArgument(_) => "amqp:invalid-field",
            Self::EntityNotFound(_) => "amqp:not-found",
            Self::EntityAlreadyExists(_) => "com.microsoft:entity-already-exists",
            Self::MessageNotFound(_) => "com.microsoft:message-not-found",
            Self::MessageLockLost(_) => "com.microsoft:message-lock-lost",
            Self::SessionCannotBeLocked(_) => "com.microsoft:session-cannot-be-locked",
            Self::SessionLockLost(_) => "com.microsoft:session-lock-lost",
            Self::QuotaExceeded(_) => "com.microsoft:quota-exceeded",
            Self::Unauthorized(_) => "amqp:unauthorized-access",
            Self::Storage(_) => "amqp:internal-error",
        }
    }
}

impl fmt::Display for ServiceBusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEntityName(name) => write!(f, "invalid Service Bus entity name `{name}`"),
            Self::EntityNotFound(name) => write!(f, "messaging entity `{name}` could not be found"),
            Self::EntityAlreadyExists(name) => {
                write!(f, "messaging entity `{name}` already exists")
            }
            Self::MessageNotFound(seq) => {
                write!(f, "message with sequence number {} was not found", seq.0)
            }
            Self::MessageLockLost(token) => write!(f, "lock lost for token `{token}`"),
            Self::SessionCannotBeLocked(reason) => write!(f, "session cannot be locked: {reason}"),
            Self::SessionLockLost(sid) => write!(f, "session lock lost for `{sid}`"),
            Self::QuotaExceeded(reason) => write!(f, "entity size quota exceeded: {reason}"),
            Self::Unauthorized(reason) => write!(f, "unauthorized: {reason}"),
            Self::InvalidArgument(reason) => write!(f, "invalid argument: {reason}"),
            Self::Storage(reason) => write!(f, "storage failure: {reason}"),
        }
    }
}

impl std::error::Error for ServiceBusError {}

#[cfg(test)]
#[allow(clippy::expect_used)] // Test assertions may panic on unexpected fixture failure.
mod tests {
    use super::*;

    #[test]
    fn parses_valid_and_rejects_invalid_entity_names() {
        let name = EntityName::parse("Orders.V1/US-East_01").expect("valid entity name");
        assert_eq!(name.as_str(), "orders.v1/us-east_01");

        for bad in ["", " ", "/leading", "trailing/", "a//b", "bad name", "a$b"] {
            assert!(
                EntityName::parse(bad).is_err(),
                "expected `{bad}` to be rejected"
            );
        }
    }

    #[test]
    fn parses_amqp_addresses_for_cbs_management_queues_dlq_and_subscriptions() {
        assert_eq!(
            EntityTarget::parse_amqp_address("$cbs").expect("cbs"),
            EntityTarget::Cbs
        );
        assert_eq!(
            EntityTarget::parse_amqp_address("orders/$management").expect("mgmt"),
            EntityTarget::Management {
                entity: Some(EntityName::parse("orders").expect("orders")),
                sub_queue: SubQueue::Main,
            }
        );
        assert_eq!(
            EntityTarget::parse_amqp_address("amqps://127.0.0.1:10040/orders/$deadletterqueue")
                .expect("uri dlq"),
            EntityTarget::Queue {
                name: EntityName::parse("orders").expect("orders"),
                sub_queue: SubQueue::DeadLetter,
            }
        );
        assert_eq!(
            EntityTarget::parse_amqp_address("/orders/$DeadLetterQueue").expect("dlq"),
            EntityTarget::Queue {
                name: EntityName::parse("orders").expect("orders"),
                sub_queue: SubQueue::DeadLetter,
            }
        );
        assert_eq!(
            EntityTarget::parse_amqp_address("events/Subscriptions/high/$deadletterqueue")
                .expect("sub dlq"),
            EntityTarget::Subscription {
                topic: EntityName::parse("events").expect("events"),
                subscription: EntityName::parse("high").expect("high"),
                sub_queue: SubQueue::DeadLetter,
            }
        );
    }

    #[test]
    fn formats_lock_token_as_uuid() {
        let token = LockToken([
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ]);
        assert_eq!(
            token.to_uuid_string(),
            "01234567-89ab-cdef-0123-456789abcdef"
        );
    }
}
