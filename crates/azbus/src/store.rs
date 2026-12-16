//! SQLite WAL broker persistence for Azbus over `azuniverse-store` and `azuniverse-clock`.

use crate::wire::{
    BrokerMessage, EntityName, LockToken, NewMessage, PropertyValue, QueueConfig, ReceiveMode,
    SequenceNumber, ServiceBusError, SubQueue,
};
use azuniverse_clock::Clock;
use azuniverse_store::anyspawn::Spawner;
use azuniverse_store::rusqlite::{OptionalExtension as _, params};
use azuniverse_store::{Location, Migration, Schema, Store, StoreError, StoreOptions};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const MIGRATION_V1: &str = r"
CREATE TABLE queues (
    name                      TEXT PRIMARY KEY,
    lock_duration_ms          INTEGER NOT NULL,
    max_delivery_count        INTEGER NOT NULL,
    default_ttl_ms            INTEGER NOT NULL,
    dead_letter_on_expiration INTEGER NOT NULL DEFAULT 0,
    next_sequence_number      INTEGER NOT NULL DEFAULT 1,
    created_at_ms             INTEGER NOT NULL
);

CREATE TABLE messages (
    entity_path               TEXT NOT NULL,
    sub_queue                 TEXT NOT NULL,
    sequence_number           INTEGER NOT NULL,
    state                     TEXT NOT NULL,
    lock_token                BLOB,
    locked_until_ms           INTEGER,
    delivery_count            INTEGER NOT NULL DEFAULT 0,
    enqueued_at_ms            INTEGER NOT NULL,
    expires_at_ms             INTEGER NOT NULL,
    message_id                TEXT,
    correlation_id            TEXT,
    session_id                TEXT,
    partition_key             TEXT,
    content_type              TEXT,
    subject                   TEXT,
    to_addr                   TEXT,
    reply_to                  TEXT,
    reply_to_session_id       TEXT,
    application_properties    TEXT NOT NULL DEFAULT '{}',
    body                      BLOB NOT NULL,
    dead_letter_reason        TEXT,
    dead_letter_description   TEXT,
    PRIMARY KEY (entity_path, sub_queue, sequence_number)
);

CREATE INDEX idx_messages_ready
    ON messages (entity_path, sub_queue, state, sequence_number);

CREATE INDEX idx_messages_lock
    ON messages (entity_path, sub_queue, lock_token);
";

const MIGRATION_V2: &str = r"
ALTER TABLE messages ADD COLUMN scheduled_enqueue_ms INTEGER;
CREATE INDEX idx_messages_scheduled
    ON messages (entity_path, state, scheduled_enqueue_ms);
";

const MIGRATION_V3: &str = r"
CREATE TABLE topics (
    name           TEXT PRIMARY KEY,
    default_ttl_ms INTEGER NOT NULL,
    created_at_ms  INTEGER NOT NULL
);

CREATE TABLE subscriptions (
    entity_path                     TEXT PRIMARY KEY,
    topic                           TEXT NOT NULL,
    name                            TEXT NOT NULL,
    lock_duration_ms                INTEGER NOT NULL,
    max_delivery_count              INTEGER NOT NULL,
    default_ttl_ms                  INTEGER NOT NULL,
    dead_letter_on_expiration       INTEGER NOT NULL DEFAULT 0,
    dead_letter_on_filter_exception INTEGER NOT NULL DEFAULT 1,
    next_sequence_number            INTEGER NOT NULL DEFAULT 1,
    created_at_ms                   INTEGER NOT NULL,
    UNIQUE(topic, name)
);

CREATE TABLE rules (
    topic         TEXT NOT NULL,
    subscription  TEXT NOT NULL,
    name          TEXT NOT NULL,
    filter_json   TEXT NOT NULL,
    action_sql    TEXT,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (topic, subscription, name)
);
";

const MIGRATION_V4: &str = r"
ALTER TABLE queues ADD COLUMN forward_to TEXT;
ALTER TABLE queues ADD COLUMN forward_dead_lettered_messages_to TEXT;
ALTER TABLE subscriptions ADD COLUMN forward_to TEXT;
ALTER TABLE subscriptions ADD COLUMN forward_dead_lettered_messages_to TEXT;
";

const MIGRATION_V5: &str = r"
ALTER TABLE queues ADD COLUMN requires_session INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queues ADD COLUMN requires_duplicate_detection INTEGER NOT NULL DEFAULT 0;
ALTER TABLE queues ADD COLUMN dedup_window_ms INTEGER NOT NULL DEFAULT 600000;
ALTER TABLE topics ADD COLUMN requires_duplicate_detection INTEGER NOT NULL DEFAULT 0;
ALTER TABLE topics ADD COLUMN dedup_window_ms INTEGER NOT NULL DEFAULT 600000;
ALTER TABLE subscriptions ADD COLUMN requires_session INTEGER NOT NULL DEFAULT 0;

CREATE TABLE dedup_window (
    entity_path   TEXT NOT NULL,
    message_id    TEXT NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    PRIMARY KEY (entity_path, message_id)
);

CREATE INDEX idx_dedup_expiry
    ON dedup_window (entity_path, expires_at_ms);

CREATE TABLE sessions (
    entity_path     TEXT NOT NULL,
    session_id      TEXT NOT NULL,
    locked_by       TEXT,
    locked_until_ms INTEGER,
    state_blob      BLOB,
    updated_at_ms   INTEGER NOT NULL,
    PRIMARY KEY (entity_path, session_id)
);
";

const MIGRATION_V6: &str = r"
ALTER TABLE queues ADD COLUMN max_size_mb INTEGER NOT NULL DEFAULT 1024;
ALTER TABLE queues ADD COLUMN auto_delete_on_idle_ms INTEGER;
ALTER TABLE queues ADD COLUMN accessed_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE topics ADD COLUMN max_size_mb INTEGER NOT NULL DEFAULT 1024;
ALTER TABLE topics ADD COLUMN auto_delete_on_idle_ms INTEGER;
ALTER TABLE topics ADD COLUMN accessed_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE subscriptions ADD COLUMN auto_delete_on_idle_ms INTEGER;
ALTER TABLE subscriptions ADD COLUMN accessed_at_ms INTEGER NOT NULL DEFAULT 0;
";

const MIGRATIONS: &[Migration] = &[
    Migration::sql(1, MIGRATION_V1),
    Migration::sql(2, MIGRATION_V2),
    Migration::sql(3, MIGRATION_V3),
    Migration::sql(4, MIGRATION_V4),
    Migration::sql(5, MIGRATION_V5),
    Migration::sql(6, MIGRATION_V6),
];

/// Azbus SQLite schema descriptor for `azuniverse-store`.
pub const BROKER_SCHEMA: Schema = Schema {
    product: "Azbus",
    store: "Broker",
    migrations: MIGRATIONS,
};

/// Durable/in-memory Azure Service Bus broker store backed by `azuniverse-store`.
#[derive(Clone)]
pub struct BrokerStore {
    pub(crate) store: Store,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) token_counter: Arc<AtomicU64>,
}

impl BrokerStore {
    /// Opens or creates the broker store using `spawner` (such as `azuniverse_runtime::exec::spawner()`).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] if SQLite initialization or migration fails.
    pub async fn open(
        location: Location,
        clock: Arc<dyn Clock>,
        spawner: Spawner,
    ) -> Result<Self, ServiceBusError> {
        let store = Store::open_with(location, BROKER_SCHEMA, StoreOptions::default(), spawner)
            .await
            .map_err(store_err)?;
        Ok(Self {
            store,
            clock,
            token_counter: Arc::new(AtomicU64::new(1)),
        })
    }

    /// Creates a queue if it does not already exist (idempotent).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn ensure_queue(&self, config: QueueConfig) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                tx.execute(
                    "INSERT OR IGNORE INTO queues (
                        name, lock_duration_ms, max_delivery_count, default_ttl_ms,
                        dead_letter_on_expiration, next_sequence_number, created_at_ms,
                        forward_to, forward_dead_lettered_messages_to,
                        requires_session, requires_duplicate_detection, dedup_window_ms,
                        max_size_mb, auto_delete_on_idle_ms, accessed_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?6)",
                    params![
                        config.name.as_str(),
                        i64::try_from(config.lock_duration_ms).unwrap_or(60_000),
                        i64::from(config.max_delivery_count),
                        i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                        i64::from(config.dead_letter_on_expiration),
                        now_ms,
                        config.forward_to.as_ref().map(EntityName::as_str),
                        config
                            .forward_dead_lettered_messages_to
                            .as_ref()
                            .map(EntityName::as_str),
                        i64::from(config.requires_session),
                        i64::from(config.requires_duplicate_detection),
                        i64::try_from(config.dedup_window_ms).unwrap_or(600_000),
                        i64::try_from(config.max_size_mb.max(1)).unwrap_or(1024),
                        config
                            .auto_delete_on_idle_ms
                            .and_then(|v| i64::try_from(v).ok()),
                    ],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Returns whether a queue with `name` exists.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn queue_exists(&self, name: EntityName) -> Result<bool, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<bool, ServiceBusError> {
                let found: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM queues WHERE name = ?1",
                        params![name.as_str()],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                Ok(found.is_some())
            })
            .await
            .map_err(store_err)?
    }

    /// Lists all configured queue names in sorted order.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn list_queues(&self) -> Result<Vec<EntityName>, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<Vec<EntityName>, ServiceBusError> {
                let mut stmt = tx
                    .prepare("SELECT name FROM queues ORDER BY name ASC")
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let raw = row.map_err(sql_err)?;
                    out.push(EntityName::parse(&raw)?);
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Atomically enqueues one or more messages onto `queue`, returning assigned sequence numbers.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the queue does not exist.
    pub async fn enqueue(
        &self,
        queue: EntityName,
        messages: Vec<NewMessage>,
    ) -> Result<Vec<SequenceNumber>, ServiceBusError> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<Vec<SequenceNumber>, ServiceBusError> {
                struct QueueMeta {
                    default_ttl_ms: i64,
                    next_seq: i64,
                    forward_to: Option<String>,
                    requires_session: bool,
                    requires_dedup: bool,
                    dedup_window_ms: i64,
                }
                let meta: Option<QueueMeta> = tx
                    .query_row(
                        "SELECT default_ttl_ms, next_sequence_number, forward_to,
                                requires_session, requires_duplicate_detection, dedup_window_ms
                         FROM queues WHERE name = ?1",
                        params![queue.as_str()],
                        |r| {
                            Ok(QueueMeta {
                                default_ttl_ms: r.get(0)?,
                                next_seq: r.get(1)?,
                                forward_to: r.get(2)?,
                                requires_session: r.get::<_, i64>(3)? != 0,
                                requires_dedup: r.get::<_, i64>(4)? != 0,
                                dedup_window_ms: r.get(5)?,
                            })
                        },
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some(meta) = meta else {
                    return Err(ServiceBusError::EntityNotFound(queue.to_string()));
                };

                if meta.requires_session
                    && messages
                        .iter()
                        .any(|m| m.session_id.as_deref().is_none_or(str::is_empty))
                {
                    return Err(ServiceBusError::InvalidArgument(format!(
                        "queue `{queue}` requires SessionId on every message"
                    )));
                }

                let mut filtered = Vec::with_capacity(messages.len());
                for msg in messages {
                    if meta.requires_dedup
                        && crate::store_sessions::is_duplicate_tx(
                            tx,
                            queue.as_str(),
                            msg.message_id.as_deref(),
                            now_ms,
                            meta.dedup_window_ms,
                        )?
                    {
                        continue;
                    }
                    filtered.push(msg);
                }

                if !filtered.is_empty() {
                    let incoming_bytes: u64 = filtered
                        .iter()
                        .map(|m| u64::try_from(m.body.len()).unwrap_or(0))
                        .fold(0u64, u64::saturating_add);
                    crate::store_quotas::check_queue_quota_and_touch_tx(
                        tx,
                        queue.as_str(),
                        incoming_bytes,
                        now_ms,
                    )?;
                }

                if let Some(dest) = meta.forward_to {
                    let mut assigned = Vec::with_capacity(filtered.len());
                    for msg in &filtered {
                        if let Some(seq) = crate::store_forward::deliver_to_destination_tx(
                            tx,
                            &dest,
                            queue.as_str(),
                            msg,
                            now_ms,
                            crate::store_forward::MAX_AUTO_FORWARD_HOPS,
                            None,
                        )? {
                            assigned.push(seq);
                        }
                    }
                    return Ok(assigned);
                }

                let default_ttl_ms = meta.default_ttl_ms;
                let mut next_seq = meta.next_seq;
                let mut assigned = Vec::with_capacity(filtered.len());
                for msg in filtered {
                    let seq = next_seq;
                    next_seq = next_seq.saturating_add(1);
                    let ttl_ms = msg
                        .ttl_ms
                        .and_then(|v| i64::try_from(v).ok())
                        .unwrap_or(default_ttl_ms);
                    let is_scheduled = msg.scheduled_enqueue_ms.is_some_and(|t| t > now_ms);
                    let state = if is_scheduled { "scheduled" } else { "active" };
                    let effective_enqueue = if is_scheduled {
                        msg.scheduled_enqueue_ms.unwrap_or(now_ms)
                    } else {
                        now_ms
                    };
                    let expires_at_ms = effective_enqueue.saturating_add(ttl_ms);
                    let props_json =
                        serde_json::to_string(&msg.application_properties).map_err(|e| {
                            ServiceBusError::Storage(format!(
                                "failed to serialize application properties: {e}"
                            ))
                        })?;
                    tx.execute(
                        "INSERT INTO messages (
                            entity_path, sub_queue, sequence_number, state,
                            delivery_count, enqueued_at_ms, expires_at_ms, scheduled_enqueue_ms,
                            message_id, correlation_id, session_id, partition_key,
                            content_type, subject, to_addr, reply_to, reply_to_session_id,
                            application_properties, body
                         ) VALUES (
                            ?1, 'main', ?2, ?3,
                            0, ?4, ?5, ?6,
                            ?7, ?8, ?9, ?10,
                            ?11, ?12, ?13, ?14, ?15,
                            ?16, ?17
                         )",
                        params![
                            queue.as_str(),
                            seq,
                            state,
                            now_ms,
                            expires_at_ms,
                            msg.scheduled_enqueue_ms,
                            msg.message_id,
                            msg.correlation_id,
                            msg.session_id,
                            msg.partition_key,
                            msg.content_type,
                            msg.subject,
                            msg.to,
                            msg.reply_to,
                            msg.reply_to_session_id,
                            props_json,
                            msg.body,
                        ],
                    )
                    .map_err(sql_err)?;
                    assigned.push(SequenceNumber(seq));
                }

                tx.execute(
                    "UPDATE queues SET next_sequence_number = ?1 WHERE name = ?2",
                    params![next_seq, queue.as_str()],
                )
                .map_err(sql_err)?;
                Ok(assigned)
            })
            .await
            .map_err(store_err)?
    }

    /// Receives up to `max_count` ready messages from `queue`/`sub_queue`.
    ///
    /// First evaluates expired locks and TTLs against the injected [`Clock`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the queue does not exist.
    pub async fn receive(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        mode: ReceiveMode,
        max_count: usize,
    ) -> Result<Vec<BrokerMessage>, ServiceBusError> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let now_ms = self.clock.now_millis();
        let counter = Arc::clone(&self.token_counter);
        let limit = i64::try_from(max_count).unwrap_or(100);
        self.store
            .write(move |tx| -> Result<Vec<BrokerMessage>, ServiceBusError> {
                let settings = load_entity_settings(tx, queue.as_str())?;
                let _ = crate::store_quotas::touch_entity_accessed_tx(tx, queue.as_str(), now_ms);
                sweep_queue(
                    tx,
                    queue.as_str(),
                    now_ms,
                    settings.max_delivery_count,
                    settings.dlq_on_expiry,
                )?;
                let lock_duration_ms = settings.lock_duration_ms;

                let mut stmt = tx
                    .prepare(
                        "SELECT sequence_number, delivery_count, enqueued_at_ms, expires_at_ms,
                                scheduled_enqueue_ms, message_id, correlation_id, session_id,
                                partition_key, content_type, subject, to_addr, reply_to,
                                reply_to_session_id, application_properties, body,
                                dead_letter_reason, dead_letter_description
                         FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2 AND state = 'active'
                         ORDER BY sequence_number ASC
                         LIMIT ?3",
                    )
                    .map_err(sql_err)?;

                let rows = stmt
                    .query_map(
                        params![queue.as_str(), sub_queue.as_tag(), limit],
                        RawMessageRow::from_row,
                    )
                    .map_err(sql_err)?;

                let mut fetched = Vec::new();
                for row in rows {
                    fetched.push(row.map_err(sql_err)?);
                }
                drop(stmt);

                let mut delivered = Vec::with_capacity(fetched.len());
                for item in fetched {
                    let new_delivery_count = item.delivery_count.saturating_add(1);
                    let (lock_token, locked_until_ms) = match mode {
                        ReceiveMode::ReceiveAndDelete => {
                            tx.execute(
                                "DELETE FROM messages
                                 WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                                params![queue.as_str(), sub_queue.as_tag(), item.sequence_number],
                            )
                            .map_err(sql_err)?;
                            (None, None)
                        }
                        ReceiveMode::PeekLock => {
                            let token = next_lock_token(&counter, now_ms, item.sequence_number);
                            let until = now_ms.saturating_add(lock_duration_ms);
                            tx.execute(
                                "UPDATE messages
                                 SET state = 'locked', lock_token = ?1, locked_until_ms = ?2,
                                     delivery_count = ?3
                                 WHERE entity_path = ?4 AND sub_queue = ?5 AND sequence_number = ?6",
                                params![
                                    token.as_bytes().as_slice(),
                                    until,
                                    new_delivery_count,
                                    queue.as_str(),
                                    sub_queue.as_tag(),
                                    item.sequence_number,
                                ],
                            )
                            .map_err(sql_err)?;
                            (Some(token), Some(until))
                        }
                    };
                    delivered.push(item.into_broker_message(
                        sub_queue,
                        lock_token,
                        locked_until_ms,
                        new_delivery_count,
                    ));
                }

                Ok(delivered)
            })
            .await
            .map_err(store_err)?
    }

    /// Completes (deletes) a locked message matching `lock_token`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageLockLost`] if the lock no longer exists or has expired.
    pub async fn complete(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let deleted = tx
                    .execute(
                        "DELETE FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2
                           AND state = 'locked' AND lock_token = ?3
                           AND locked_until_ms > ?4",
                        params![
                            queue.as_str(),
                            sub_queue.as_tag(),
                            lock_token.as_bytes().as_slice(),
                            now_ms,
                        ],
                    )
                    .map_err(sql_err)?;
                if deleted == 0 {
                    return Err(ServiceBusError::MessageLockLost(
                        lock_token.to_uuid_string(),
                    ));
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Abandons a locked message, returning it to `active` or dead-lettering it if `max_delivery_count` is reached.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageLockLost`] if the lock no longer exists or has expired.
    pub async fn abandon(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let max_delivery_count =
                    load_entity_settings(tx, queue.as_str())?.max_delivery_count;

                let found: Option<(i64, i64)> = tx
                    .query_row(
                        "SELECT sequence_number, delivery_count FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2
                           AND state = 'locked' AND lock_token = ?3
                           AND locked_until_ms > ?4",
                        params![
                            queue.as_str(),
                            sub_queue.as_tag(),
                            lock_token.as_bytes().as_slice(),
                            now_ms,
                        ],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some((seq, delivery_count)) = found else {
                    return Err(ServiceBusError::MessageLockLost(
                        lock_token.to_uuid_string(),
                    ));
                };

                if sub_queue == SubQueue::Main && delivery_count >= max_delivery_count {
                    move_to_dlq(
                        tx,
                        queue.as_str(),
                        seq,
                        "MaxDeliveryCountExceeded",
                        "Message could not be consumed after maximum delivery attempts.",
                        now_ms,
                    )?;
                } else {
                    tx.execute(
                        "UPDATE messages
                         SET state = 'active', lock_token = NULL, locked_until_ms = NULL
                         WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                        params![queue.as_str(), sub_queue.as_tag(), seq],
                    )
                    .map_err(sql_err)?;
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Moves a locked message to `$deadletterqueue` (or deletes it if already in DLQ).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageLockLost`] if the lock no longer exists or has expired.
    pub async fn dead_letter(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
        reason: String,
        description: String,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let seq: Option<i64> = tx
                    .query_row(
                        "SELECT sequence_number FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2
                           AND state = 'locked' AND lock_token = ?3
                           AND locked_until_ms > ?4",
                        params![
                            queue.as_str(),
                            sub_queue.as_tag(),
                            lock_token.as_bytes().as_slice(),
                            now_ms,
                        ],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some(seq) = seq else {
                    return Err(ServiceBusError::MessageLockLost(
                        lock_token.to_uuid_string(),
                    ));
                };

                if sub_queue == SubQueue::Main {
                    move_to_dlq(tx, queue.as_str(), seq, &reason, &description, now_ms)?;
                } else {
                    tx.execute(
                        "DELETE FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                        params![queue.as_str(), sub_queue.as_tag(), seq],
                    )
                    .map_err(sql_err)?;
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Peeks up to `max_count` messages at or after `from_sequence_number` without locking them.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the queue does not exist.
    pub async fn peek(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        from_sequence_number: SequenceNumber,
        max_count: usize,
    ) -> Result<Vec<BrokerMessage>, ServiceBusError> {
        if max_count == 0 {
            return Ok(Vec::new());
        }
        let now_ms = self.clock.now_millis();
        let limit = i64::try_from(max_count).unwrap_or(100);
        self.store
            .write(move |tx| -> Result<Vec<BrokerMessage>, ServiceBusError> {
                let settings = load_entity_settings(tx, queue.as_str())?;
                sweep_queue(
                    tx,
                    queue.as_str(),
                    now_ms,
                    settings.max_delivery_count,
                    settings.dlq_on_expiry,
                )?;

                let mut stmt = tx
                    .prepare(
                        "SELECT sequence_number, delivery_count, enqueued_at_ms, expires_at_ms,
                                scheduled_enqueue_ms, message_id, correlation_id, session_id,
                                partition_key, content_type, subject, to_addr, reply_to,
                                reply_to_session_id, application_properties, body,
                                dead_letter_reason, dead_letter_description
                         FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number >= ?3
                         ORDER BY sequence_number ASC
                         LIMIT ?4",
                    )
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map(
                        params![
                            queue.as_str(),
                            sub_queue.as_tag(),
                            from_sequence_number.0,
                            limit
                        ],
                        RawMessageRow::from_row,
                    )
                    .map_err(sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let item = row.map_err(sql_err)?;
                    let dc = item.delivery_count;
                    out.push(item.into_broker_message(sub_queue, None, None, dc));
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Renews the exclusive lock on `lock_token`, returning the new expiration timestamp in Unix ms.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageLockLost`] if the lock no longer exists or has expired.
    pub async fn renew_lock(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    ) -> Result<i64, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<i64, ServiceBusError> {
                let lock_duration_ms = load_entity_settings(tx, queue.as_str())?.lock_duration_ms;
                let new_until = now_ms.saturating_add(lock_duration_ms);
                let updated = tx
                    .execute(
                        "UPDATE messages
                         SET locked_until_ms = ?1
                         WHERE entity_path = ?2 AND sub_queue = ?3
                           AND state = 'locked' AND lock_token = ?4
                           AND locked_until_ms > ?5",
                        params![
                            new_until,
                            queue.as_str(),
                            sub_queue.as_tag(),
                            lock_token.as_bytes().as_slice(),
                            now_ms,
                        ],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::MessageLockLost(
                        lock_token.to_uuid_string(),
                    ));
                }
                Ok(new_until)
            })
            .await
            .map_err(store_err)?
    }

    /// Defers a locked message so it is skipped by normal receives until requested by sequence number.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageLockLost`] if the lock no longer exists or has expired.
    pub async fn defer(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let updated = tx
                    .execute(
                        "UPDATE messages
                         SET state = 'deferred', lock_token = NULL, locked_until_ms = NULL
                         WHERE entity_path = ?1 AND sub_queue = ?2
                           AND state = 'locked' AND lock_token = ?3
                           AND locked_until_ms > ?4",
                        params![
                            queue.as_str(),
                            sub_queue.as_tag(),
                            lock_token.as_bytes().as_slice(),
                            now_ms,
                        ],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::MessageLockLost(
                        lock_token.to_uuid_string(),
                    ));
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Receives deferred messages by their exact `sequence_numbers`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageNotFound`] if any requested sequence number is not deferred.
    pub async fn receive_by_sequence_number(
        &self,
        queue: EntityName,
        sub_queue: SubQueue,
        sequence_numbers: Vec<SequenceNumber>,
        mode: ReceiveMode,
    ) -> Result<Vec<BrokerMessage>, ServiceBusError> {
        if sequence_numbers.is_empty() {
            return Ok(Vec::new());
        }
        let now_ms = self.clock.now_millis();
        let counter = Arc::clone(&self.token_counter);
        self.store
            .write(move |tx| -> Result<Vec<BrokerMessage>, ServiceBusError> {
                let lock_duration_ms = load_entity_settings(tx, queue.as_str())?.lock_duration_ms;

                let mut delivered = Vec::with_capacity(sequence_numbers.len());
                for seq in sequence_numbers {
                    let item: Option<RawMessageRow> = tx
                        .query_row(
                            "SELECT sequence_number, delivery_count, enqueued_at_ms, expires_at_ms,
                                    scheduled_enqueue_ms, message_id, correlation_id, session_id,
                                    partition_key, content_type, subject, to_addr, reply_to,
                                    reply_to_session_id, application_properties, body,
                                    dead_letter_reason, dead_letter_description
                             FROM messages
                             WHERE entity_path = ?1 AND sub_queue = ?2
                               AND sequence_number = ?3 AND state = 'deferred'",
                            params![queue.as_str(), sub_queue.as_tag(), seq.0],
                            RawMessageRow::from_row,
                        )
                        .optional()
                        .map_err(sql_err)?;
                    let Some(item) = item else {
                        return Err(ServiceBusError::MessageNotFound(seq));
                    };

                    let new_delivery_count = item.delivery_count.saturating_add(1);
                    let (lock_token, locked_until_ms) = match mode {
                        ReceiveMode::ReceiveAndDelete => {
                            tx.execute(
                                "DELETE FROM messages
                                 WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                                params![queue.as_str(), sub_queue.as_tag(), seq.0],
                            )
                            .map_err(sql_err)?;
                            (None, None)
                        }
                        ReceiveMode::PeekLock => {
                            let token = next_lock_token(&counter, now_ms, seq.0);
                            let until = now_ms.saturating_add(lock_duration_ms);
                            tx.execute(
                                "UPDATE messages
                                 SET state = 'locked', lock_token = ?1, locked_until_ms = ?2,
                                     delivery_count = ?3
                                 WHERE entity_path = ?4 AND sub_queue = ?5 AND sequence_number = ?6",
                                params![
                                    token.as_bytes().as_slice(),
                                    until,
                                    new_delivery_count,
                                    queue.as_str(),
                                    sub_queue.as_tag(),
                                    seq.0,
                                ],
                            )
                            .map_err(sql_err)?;
                            (Some(token), Some(until))
                        }
                    };
                    delivered.push(item.into_broker_message(
                        sub_queue,
                        lock_token,
                        locked_until_ms,
                        new_delivery_count,
                    ));
                }
                Ok(delivered)
            })
            .await
            .map_err(store_err)?
    }

    /// Cancels scheduled messages by `sequence_numbers`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::MessageNotFound`] if any sequence number is not currently scheduled.
    pub async fn cancel_scheduled(
        &self,
        queue: EntityName,
        sequence_numbers: Vec<SequenceNumber>,
    ) -> Result<(), ServiceBusError> {
        if sequence_numbers.is_empty() {
            return Ok(());
        }
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let settings = load_entity_settings(tx, queue.as_str())?;
                sweep_queue(
                    tx,
                    queue.as_str(),
                    now_ms,
                    settings.max_delivery_count,
                    settings.dlq_on_expiry,
                )?;

                for seq in sequence_numbers {
                    let deleted = tx
                        .execute(
                            "DELETE FROM messages
                             WHERE entity_path = ?1 AND sub_queue = 'main'
                               AND sequence_number = ?2 AND state = 'scheduled'",
                            params![queue.as_str(), seq.0],
                        )
                        .map_err(sql_err)?;
                    if deleted == 0 {
                        return Err(ServiceBusError::MessageNotFound(seq));
                    }
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }
}

pub(crate) struct RawMessageRow {
    pub(crate) sequence_number: i64,
    pub(crate) delivery_count: i64,
    enqueued_at_ms: i64,
    expires_at_ms: i64,
    scheduled_enqueue_ms: Option<i64>,
    message_id: Option<String>,
    correlation_id: Option<String>,
    session_id: Option<String>,
    partition_key: Option<String>,
    content_type: Option<String>,
    subject: Option<String>,
    to: Option<String>,
    reply_to: Option<String>,
    reply_to_session_id: Option<String>,
    app_props_json: String,
    body: Vec<u8>,
    dead_letter_reason: Option<String>,
    dead_letter_description: Option<String>,
}

impl RawMessageRow {
    pub(crate) fn from_row(
        r: &azuniverse_store::rusqlite::Row<'_>,
    ) -> azuniverse_store::rusqlite::Result<Self> {
        Ok(Self {
            sequence_number: r.get(0)?,
            delivery_count: r.get(1)?,
            enqueued_at_ms: r.get(2)?,
            expires_at_ms: r.get(3)?,
            scheduled_enqueue_ms: r.get(4)?,
            message_id: r.get(5)?,
            correlation_id: r.get(6)?,
            session_id: r.get(7)?,
            partition_key: r.get(8)?,
            content_type: r.get(9)?,
            subject: r.get(10)?,
            to: r.get(11)?,
            reply_to: r.get(12)?,
            reply_to_session_id: r.get(13)?,
            app_props_json: r.get(14)?,
            body: r.get(15)?,
            dead_letter_reason: r.get(16)?,
            dead_letter_description: r.get(17)?,
        })
    }

    pub(crate) fn into_broker_message(
        self,
        sub_queue: SubQueue,
        lock_token: Option<LockToken>,
        locked_until_ms: Option<i64>,
        delivery_count: i64,
    ) -> BrokerMessage {
        let app_props: BTreeMap<String, PropertyValue> =
            serde_json::from_str(&self.app_props_json).unwrap_or_default();
        BrokerMessage {
            sequence_number: SequenceNumber(self.sequence_number),
            sub_queue,
            lock_token,
            locked_until_ms,
            delivery_count: u32::try_from(delivery_count).unwrap_or(u32::MAX),
            enqueued_at_ms: self.enqueued_at_ms,
            expires_at_ms: self.expires_at_ms,
            scheduled_enqueue_ms: self.scheduled_enqueue_ms,
            message_id: self.message_id,
            correlation_id: self.correlation_id,
            session_id: self.session_id,
            partition_key: self.partition_key,
            content_type: self.content_type,
            subject: self.subject,
            to: self.to,
            reply_to: self.reply_to,
            reply_to_session_id: self.reply_to_session_id,
            application_properties: app_props,
            body: self.body,
            dead_letter_reason: self.dead_letter_reason,
            dead_letter_description: self.dead_letter_description,
        }
    }
}

pub(crate) fn sweep_queue(
    tx: &azuniverse_store::rusqlite::Transaction<'_>,
    queue: &str,
    now_ms: i64,
    max_delivery_count: i64,
    dlq_on_expiry: bool,
) -> Result<(), ServiceBusError> {
    // 0. Promote due scheduled messages to active.
    tx.execute(
        "UPDATE messages
         SET state = 'active', enqueued_at_ms = COALESCE(scheduled_enqueue_ms, enqueued_at_ms)
         WHERE entity_path = ?1 AND sub_queue = 'main'
           AND state = 'scheduled' AND scheduled_enqueue_ms <= ?2",
        params![queue, now_ms],
    )
    .map_err(sql_err)?;

    // 1. Move expired-lock messages that exceeded max_delivery_count to DLQ.
    let mut expired_dlq_stmt = tx
        .prepare(
            "SELECT sequence_number FROM messages
             WHERE entity_path = ?1 AND sub_queue = 'main'
               AND state = 'locked' AND locked_until_ms <= ?2
               AND delivery_count >= ?3",
        )
        .map_err(sql_err)?;
    let expired_dlq: Vec<i64> = expired_dlq_stmt
        .query_map(params![queue, now_ms, max_delivery_count], |r| r.get(0))
        .map_err(sql_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_err)?;
    drop(expired_dlq_stmt);

    for seq in expired_dlq {
        move_to_dlq(
            tx,
            queue,
            seq,
            "MaxDeliveryCountExceeded",
            "Message lock expired after reaching MaxDeliveryCount.",
            now_ms,
        )?;
    }

    // 2. Unlock remaining expired-lock messages back to active.
    tx.execute(
        "UPDATE messages
         SET state = 'active', lock_token = NULL, locked_until_ms = NULL
         WHERE entity_path = ?1 AND state = 'locked' AND locked_until_ms <= ?2",
        params![queue, now_ms],
    )
    .map_err(sql_err)?;

    // 3. Expire TTL-elapsed active main-queue messages.
    if dlq_on_expiry {
        let mut ttl_stmt = tx
            .prepare(
                "SELECT sequence_number FROM messages
                 WHERE entity_path = ?1 AND sub_queue = 'main'
                   AND state = 'active' AND expires_at_ms <= ?2",
            )
            .map_err(sql_err)?;
        let expired: Vec<i64> = ttl_stmt
            .query_map(params![queue, now_ms], |r| r.get(0))
            .map_err(sql_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_err)?;
        drop(ttl_stmt);
        for seq in expired {
            move_to_dlq(
                tx,
                queue,
                seq,
                "TTLExpiredException",
                "The message expired before it could be consumed.",
                now_ms,
            )?;
        }
    } else {
        tx.execute(
            "DELETE FROM messages
             WHERE entity_path = ?1 AND sub_queue = 'main'
               AND state = 'active' AND expires_at_ms <= ?2",
            params![queue, now_ms],
        )
        .map_err(sql_err)?;
    }
    Ok(())
}

fn move_to_dlq(
    tx: &azuniverse_store::rusqlite::Transaction<'_>,
    queue: &str,
    seq: i64,
    reason: &str,
    description: &str,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    crate::store_forward::move_or_forward_dlq_tx(tx, queue, seq, reason, description, now_ms)
}

pub(crate) fn next_lock_token(counter: &AtomicU64, now_ms: i64, seq: i64) -> LockToken {
    let n = counter.fetch_add(1, Ordering::Relaxed);
    let mut bytes = [0u8; 16];
    bytes[..8]
        .copy_from_slice(&(now_ms as u64 ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15)).to_be_bytes());
    bytes[8..]
        .copy_from_slice(&((seq as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9) ^ n).to_be_bytes());
    // Set UUID v4 version/variant bits for strict SDK UUID parsers.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    LockToken(bytes)
}

pub(crate) fn store_err(error: StoreError) -> ServiceBusError {
    ServiceBusError::Storage(error.to_string())
}

pub(crate) fn sql_err(error: azuniverse_store::rusqlite::Error) -> ServiceBusError {
    ServiceBusError::Storage(error.to_string())
}

pub(crate) struct EntitySettings {
    pub(crate) lock_duration_ms: i64,
    pub(crate) max_delivery_count: i64,
    pub(crate) dlq_on_expiry: bool,
}

pub(crate) fn load_entity_settings(
    tx: &azuniverse_store::rusqlite::Transaction<'_>,
    entity_path: &str,
) -> Result<EntitySettings, ServiceBusError> {
    let from_queue: Option<(i64, i64, i64)> = tx
        .query_row(
            "SELECT lock_duration_ms, max_delivery_count, dead_letter_on_expiration
             FROM queues WHERE name = ?1",
            params![entity_path],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(sql_err)?;
    if let Some((lock_duration_ms, max_delivery_count, dlq)) = from_queue {
        return Ok(EntitySettings {
            lock_duration_ms,
            max_delivery_count,
            dlq_on_expiry: dlq != 0,
        });
    }
    let from_sub: Option<(i64, i64, i64)> = tx
        .query_row(
            "SELECT lock_duration_ms, max_delivery_count, dead_letter_on_expiration
             FROM subscriptions WHERE entity_path = ?1",
            params![entity_path],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(sql_err)?;
    let Some((lock_duration_ms, max_delivery_count, dlq)) = from_sub else {
        return Err(ServiceBusError::EntityNotFound(entity_path.to_owned()));
    };
    Ok(EntitySettings {
        lock_duration_ms,
        max_delivery_count,
        dlq_on_expiry: dlq != 0,
    })
}
