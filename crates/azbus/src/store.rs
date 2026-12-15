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

const MIGRATIONS: &[Migration] = &[Migration::sql(1, MIGRATION_V1)];

/// Azbus SQLite schema descriptor for `azuniverse-store`.
pub const BROKER_SCHEMA: Schema = Schema {
    product: "Azbus",
    store: "Broker",
    migrations: MIGRATIONS,
};

/// Durable/in-memory Azure Service Bus broker store backed by `azuniverse-store`.
#[derive(Clone)]
pub struct BrokerStore {
    store: Store,
    clock: Arc<dyn Clock>,
    token_counter: Arc<AtomicU64>,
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
                        dead_letter_on_expiration, next_sequence_number, created_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)",
                    params![
                        config.name.as_str(),
                        i64::try_from(config.lock_duration_ms).unwrap_or(60_000),
                        i64::from(config.max_delivery_count),
                        i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                        i64::from(config.dead_letter_on_expiration),
                        now_ms,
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
                let row: Option<(i64, i64)> = tx
                    .query_row(
                        "SELECT default_ttl_ms, next_sequence_number FROM queues WHERE name = ?1",
                        params![queue.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some((default_ttl_ms, mut next_seq)) = row else {
                    return Err(ServiceBusError::EntityNotFound(queue.to_string()));
                };

                let mut assigned = Vec::with_capacity(messages.len());
                for msg in messages {
                    let seq = next_seq;
                    next_seq = next_seq.saturating_add(1);
                    let ttl_ms = msg
                        .ttl_ms
                        .and_then(|v| i64::try_from(v).ok())
                        .unwrap_or(default_ttl_ms);
                    let expires_at_ms = now_ms.saturating_add(ttl_ms);
                    let props_json =
                        serde_json::to_string(&msg.application_properties).map_err(|e| {
                            ServiceBusError::Storage(format!(
                                "failed to serialize application properties: {e}"
                            ))
                        })?;
                    tx.execute(
                        "INSERT INTO messages (
                            entity_path, sub_queue, sequence_number, state,
                            delivery_count, enqueued_at_ms, expires_at_ms,
                            message_id, correlation_id, session_id, partition_key,
                            content_type, subject, to_addr, reply_to, reply_to_session_id,
                            application_properties, body
                         ) VALUES (
                            ?1, 'main', ?2, 'active',
                            0, ?3, ?4,
                            ?5, ?6, ?7, ?8,
                            ?9, ?10, ?11, ?12, ?13,
                            ?14, ?15
                         )",
                        params![
                            queue.as_str(),
                            seq,
                            now_ms,
                            expires_at_ms,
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
                let row: Option<(i64, i64, i64)> = tx
                    .query_row(
                        "SELECT lock_duration_ms, max_delivery_count, dead_letter_on_expiration
                         FROM queues WHERE name = ?1",
                        params![queue.as_str()],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some((lock_duration_ms, max_delivery_count, dlq_on_expiry)) = row else {
                    return Err(ServiceBusError::EntityNotFound(queue.to_string()));
                };

                sweep_queue(
                    tx,
                    queue.as_str(),
                    now_ms,
                    max_delivery_count,
                    dlq_on_expiry != 0,
                )?;

                let mut stmt = tx
                    .prepare(
                        "SELECT sequence_number, delivery_count, enqueued_at_ms, expires_at_ms,
                                message_id, correlation_id, session_id, partition_key,
                                content_type, subject, to_addr, reply_to, reply_to_session_id,
                                application_properties, body, dead_letter_reason, dead_letter_description
                         FROM messages
                         WHERE entity_path = ?1 AND sub_queue = ?2 AND state = 'active'
                         ORDER BY sequence_number ASC
                         LIMIT ?3",
                    )
                    .map_err(sql_err)?;

                let rows = stmt
                    .query_map(params![queue.as_str(), sub_queue.as_tag(), limit], |r| {
                        Ok(RawMessageRow {
                            sequence_number: r.get(0)?,
                            delivery_count: r.get(1)?,
                            enqueued_at_ms: r.get(2)?,
                            expires_at_ms: r.get(3)?,
                            message_id: r.get(4)?,
                            correlation_id: r.get(5)?,
                            session_id: r.get(6)?,
                            partition_key: r.get(7)?,
                            content_type: r.get(8)?,
                            subject: r.get(9)?,
                            to: r.get(10)?,
                            reply_to: r.get(11)?,
                            reply_to_session_id: r.get(12)?,
                            app_props_json: r.get(13)?,
                            body: r.get(14)?,
                            dead_letter_reason: r.get(15)?,
                            dead_letter_description: r.get(16)?,
                        })
                    })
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
                    let app_props: BTreeMap<String, PropertyValue> =
                        serde_json::from_str(&item.app_props_json).unwrap_or_default();
                    delivered.push(BrokerMessage {
                        sequence_number: SequenceNumber(item.sequence_number),
                        sub_queue,
                        lock_token,
                        locked_until_ms,
                        delivery_count: u32::try_from(new_delivery_count).unwrap_or(u32::MAX),
                        enqueued_at_ms: item.enqueued_at_ms,
                        expires_at_ms: item.expires_at_ms,
                        message_id: item.message_id,
                        correlation_id: item.correlation_id,
                        session_id: item.session_id,
                        partition_key: item.partition_key,
                        content_type: item.content_type,
                        subject: item.subject,
                        to: item.to,
                        reply_to: item.reply_to,
                        reply_to_session_id: item.reply_to_session_id,
                        application_properties: app_props,
                        body: item.body,
                        dead_letter_reason: item.dead_letter_reason,
                        dead_letter_description: item.dead_letter_description,
                    });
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
                let max_delivery_count: i64 = tx
                    .query_row(
                        "SELECT max_delivery_count FROM queues WHERE name = ?1",
                        params![queue.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?
                    .ok_or_else(|| ServiceBusError::EntityNotFound(queue.to_string()))?;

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
                    move_to_dlq(tx, queue.as_str(), seq, &reason, &description)?;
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
}

struct RawMessageRow {
    sequence_number: i64,
    delivery_count: i64,
    enqueued_at_ms: i64,
    expires_at_ms: i64,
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

fn sweep_queue(
    tx: &azuniverse_store::rusqlite::Transaction<'_>,
    queue: &str,
    now_ms: i64,
    max_delivery_count: i64,
    dlq_on_expiry: bool,
) -> Result<(), ServiceBusError> {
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
) -> Result<(), ServiceBusError> {
    tx.execute(
        "UPDATE messages
         SET sub_queue = 'dlq', state = 'active', lock_token = NULL, locked_until_ms = NULL,
             dead_letter_reason = ?1, dead_letter_description = ?2
         WHERE entity_path = ?3 AND sub_queue = 'main' AND sequence_number = ?4",
        params![reason, description, queue, seq],
    )
    .map_err(sql_err)?;
    Ok(())
}

fn next_lock_token(counter: &AtomicU64, now_ms: i64, seq: i64) -> LockToken {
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

fn store_err(error: StoreError) -> ServiceBusError {
    ServiceBusError::Storage(error.to_string())
}

fn sql_err(error: azuniverse_store::rusqlite::Error) -> ServiceBusError {
    ServiceBusError::Storage(error.to_string())
}

#[cfg(test)]
#[allow(clippy::expect_used)] // Test assertions may panic on unexpected store failure.
mod tests {
    use super::*;
    use azuniverse_clock::{TestClock, parse_duration, parse_instant};
    use azuniverse_runtime::boot::{BootOptions, block_on_with};
    use azuniverse_runtime::exec;

    #[test]
    fn enqueue_peek_lock_complete_and_clock_driven_lock_expiry() {
        let clock = Arc::new(TestClock::frozen(
            parse_instant("2026-01-01T00:00:00Z").expect("instant"),
        ));
        let clock_for_test = Arc::clone(&clock);
        block_on_with(&BootOptions::new("azbus-store-test"), move |_| async move {
            let store =
                BrokerStore::open(Location::Memory, clock_for_test.clone(), exec::spawner())
                    .await
                    .expect("open store");
            let queue = EntityName::parse("orders").expect("queue name");
            let mut cfg = QueueConfig::new(queue.clone());
            cfg.lock_duration_ms = 30_000;
            cfg.max_delivery_count = 2;
            cfg.dead_letter_on_expiration = true;
            store.ensure_queue(cfg).await.expect("ensure queue");

            let seqs = store
                .enqueue(
                    queue.clone(),
                    vec![
                        NewMessage {
                            message_id: Some("m-1".to_owned()),
                            body: b"first".to_vec(),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            message_id: Some("m-2".to_owned()),
                            body: b"second".to_vec(),
                            ttl_ms: Some(10_000),
                            ..NewMessage::default()
                        },
                    ],
                )
                .await
                .expect("enqueue");
            assert_eq!(seqs, vec![SequenceNumber(1), SequenceNumber(2)]);

            // Receive first message in PeekLock mode and let lock expire via TestClock.
            let batch1 = store
                .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 1)
                .await
                .expect("receive 1");
            assert_eq!(batch1.len(), 1);
            assert_eq!(batch1[0].delivery_count, 1);
            let token1 = batch1[0].lock_token.expect("lock token");

            // Advance 30s -> m-1 lock expires (unlocked back to active) AND m-2 TTL expires -> DLQ.
            clock_for_test.advance(parse_duration("PT30S").expect("30s"));

            // Completing with the expired lock token must fail with MessageLockLost.
            assert!(matches!(
                store.complete(queue.clone(), SubQueue::Main, token1).await,
                Err(ServiceBusError::MessageLockLost(_))
            ));

            // Next receive gets m-1 (delivery_count = 2); abandoning it hits max_delivery_count=2 -> DLQ.
            let batch2 = store
                .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 5)
                .await
                .expect("receive 2");
            assert_eq!(batch2.len(), 1);
            assert_eq!(batch2[0].message_id.as_deref(), Some("m-1"));
            assert_eq!(batch2[0].delivery_count, 2);
            let token2 = batch2[0].lock_token.expect("token 2");
            store
                .abandon(queue.clone(), SubQueue::Main, token2)
                .await
                .expect("abandon to dlq");

            // Both m-2 (TTL expired) and m-1 (max delivery count) should now be in $deadletterqueue.
            let dlq = store
                .receive(
                    queue.clone(),
                    SubQueue::DeadLetter,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("dlq receive");
            assert_eq!(dlq.len(), 2);
            assert_eq!(
                dlq[0].dead_letter_reason.as_deref(),
                Some("MaxDeliveryCountExceeded")
            );
            assert_eq!(
                dlq[1].dead_letter_reason.as_deref(),
                Some("TTLExpiredException")
            );
        })
        .expect("arty block_on");
    }
}
