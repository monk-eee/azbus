//! Duplicate detection window and Message Sessions persistence on [`BrokerStore`] (ADR-0007).

use crate::store::{
    BrokerStore, RawMessageRow, load_entity_settings, next_lock_token, sql_err, store_err,
    sweep_queue,
};
use crate::wire::{BrokerMessage, EntityName, ReceiveMode, ServiceBusError, SubQueue};
use azuniverse_store::rusqlite::{OptionalExtension as _, Transaction, params};
use std::sync::Arc;

/// Checks and records `(entity_path, message_id)` inside the sliding duplicate-detection window.
///
/// Returns `Ok(true)` if the message is a duplicate (caller must silently skip enqueueing),
/// or `Ok(false)` if it is new and has been recorded until `now_ms + window_ms`.
pub(crate) fn is_duplicate_tx(
    tx: &Transaction<'_>,
    entity_path: &str,
    message_id: Option<&str>,
    now_ms: i64,
    window_ms: i64,
) -> Result<bool, ServiceBusError> {
    let Some(msg_id) = message_id.filter(|s| !s.is_empty()) else {
        return Ok(false);
    };
    tx.execute(
        "DELETE FROM dedup_window WHERE entity_path = ?1 AND expires_at_ms <= ?2",
        params![entity_path, now_ms],
    )
    .map_err(sql_err)?;

    let existing: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM dedup_window WHERE entity_path = ?1 AND message_id = ?2",
            params![entity_path, msg_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql_err)?;
    if existing.is_some() {
        return Ok(true);
    }

    let expires_at_ms = now_ms.saturating_add(window_ms);
    tx.execute(
        "INSERT INTO dedup_window (entity_path, message_id, expires_at_ms)
         VALUES (?1, ?2, ?3)",
        params![entity_path, msg_id, expires_at_ms],
    )
    .map_err(sql_err)?;
    Ok(false)
}

impl BrokerStore {
    /// Returns whether a queue or subscription requires sessions.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the entity does not exist.
    pub async fn entity_requires_session(
        &self,
        entity_path: EntityName,
    ) -> Result<bool, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<bool, ServiceBusError> {
                if let Some(req) = tx
                    .query_row(
                        "SELECT requires_session FROM queues WHERE name = ?1",
                        params![entity_path.as_str()],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()
                    .map_err(sql_err)?
                {
                    return Ok(req != 0);
                }
                if let Some(req) = tx
                    .query_row(
                        "SELECT requires_session FROM subscriptions WHERE entity_path = ?1",
                        params![entity_path.as_str()],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()
                    .map_err(sql_err)?
                {
                    return Ok(req != 0);
                }
                Err(ServiceBusError::EntityNotFound(entity_path.to_string()))
            })
            .await
            .map_err(store_err)?
    }

    /// Acquires an exclusive session lock for a specific `session_id`, or picks the next
    /// available unlocked session with active messages when `requested_session` is `None`.
    ///
    /// Returns `(session_id, locked_until_ms)`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::SessionCannotBeLocked`] if the session is locked by another owner
    /// or no unlocked sessions have active messages.
    pub async fn acquire_session_lock(
        &self,
        entity_path: EntityName,
        requested_session: Option<String>,
        owner: String,
    ) -> Result<(String, i64), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(String, i64), ServiceBusError> {
                let settings = load_entity_settings(tx, entity_path.as_str())?;
                sweep_queue(
                    tx,
                    entity_path.as_str(),
                    now_ms,
                    settings.max_delivery_count,
                    settings.dlq_on_expiry,
                )?;
                let until_ms = now_ms.saturating_add(settings.lock_duration_ms);

                let chosen_sid = match requested_session {
                    Some(sid) => {
                        let holder: Option<(Option<String>, Option<i64>)> = tx
                            .query_row(
                                "SELECT locked_by, locked_until_ms FROM sessions
                                 WHERE entity_path = ?1 AND session_id = ?2",
                                params![entity_path.as_str(), sid],
                                |r| Ok((r.get(0)?, r.get(1)?)),
                            )
                            .optional()
                            .map_err(sql_err)?;
                        if let Some((Some(cur_owner), Some(cur_until))) = holder
                            && cur_until > now_ms
                            && cur_owner != owner
                        {
                            return Err(ServiceBusError::SessionCannotBeLocked(format!(
                                "session `{sid}` is already locked"
                            )));
                        }
                        sid
                    }
                    None => {
                        let next_sid: Option<String> = tx
                            .query_row(
                                "SELECT m.session_id
                                 FROM messages m
                                 LEFT JOIN sessions s
                                   ON s.entity_path = m.entity_path AND s.session_id = m.session_id
                                 WHERE m.entity_path = ?1 AND m.sub_queue = 'main'
                                   AND m.state = 'active' AND m.session_id IS NOT NULL
                                   AND (s.locked_by IS NULL OR s.locked_until_ms <= ?2 OR s.locked_by = ?3)
                                 ORDER BY m.sequence_number ASC
                                 LIMIT 1",
                                params![entity_path.as_str(), now_ms, owner],
                                |r| r.get(0),
                            )
                            .optional()
                            .map_err(sql_err)?;
                        next_sid.ok_or_else(|| {
                            ServiceBusError::SessionCannotBeLocked(
                                "no available sessions with active messages".to_owned(),
                            )
                        })?
                    }
                };

                tx.execute(
                    "INSERT INTO sessions (entity_path, session_id, locked_by, locked_until_ms, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(entity_path, session_id)
                     DO UPDATE SET locked_by = excluded.locked_by,
                                   locked_until_ms = excluded.locked_until_ms,
                                   updated_at_ms = excluded.updated_at_ms",
                    params![entity_path.as_str(), chosen_sid, owner, until_ms, now_ms],
                )
                .map_err(sql_err)?;

                Ok((chosen_sid, until_ms))
            })
            .await
            .map_err(store_err)?
    }

    /// Releases a session lock held by `owner` (called on link detach or connection close).
    pub async fn release_session_lock(
        &self,
        entity_path: EntityName,
        session_id: String,
        owner: String,
    ) -> Result<(), ServiceBusError> {
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                tx.execute(
                    "UPDATE sessions
                     SET locked_by = NULL, locked_until_ms = NULL
                     WHERE entity_path = ?1 AND session_id = ?2 AND locked_by = ?3",
                    params![entity_path.as_str(), session_id, owner],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Receives up to `max_count` ready messages scoped to one `session_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the entity does not exist.
    pub async fn receive_for_session(
        &self,
        entity_path: EntityName,
        sub_queue: SubQueue,
        session_id: String,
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
                let settings = load_entity_settings(tx, entity_path.as_str())?;
                sweep_queue(
                    tx,
                    entity_path.as_str(),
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
                         WHERE entity_path = ?1 AND sub_queue = ?2
                           AND state = 'active' AND session_id = ?3
                         ORDER BY sequence_number ASC
                         LIMIT ?4",
                    )
                    .map_err(sql_err)?;
                let fetched: Vec<RawMessageRow> = stmt
                    .query_map(
                        params![entity_path.as_str(), sub_queue.as_tag(), session_id, limit],
                        RawMessageRow::from_row,
                    )
                    .map_err(sql_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_err)?;
                drop(stmt);

                let mut delivered = Vec::with_capacity(fetched.len());
                for item in fetched {
                    let new_delivery_count = item.delivery_count.saturating_add(1);
                    let (lock_token, locked_until_ms) = match mode {
                        ReceiveMode::ReceiveAndDelete => {
                            tx.execute(
                                "DELETE FROM messages
                                 WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                                params![
                                    entity_path.as_str(),
                                    sub_queue.as_tag(),
                                    item.sequence_number
                                ],
                            )
                            .map_err(sql_err)?;
                            (None, None)
                        }
                        ReceiveMode::PeekLock => {
                            let token = next_lock_token(&counter, now_ms, item.sequence_number);
                            let until = now_ms.saturating_add(settings.lock_duration_ms);
                            tx.execute(
                                "UPDATE messages
                                 SET state = 'locked', lock_token = ?1, locked_until_ms = ?2,
                                     delivery_count = ?3
                                 WHERE entity_path = ?4 AND sub_queue = ?5 AND sequence_number = ?6",
                                params![
                                    token.as_bytes().as_slice(),
                                    until,
                                    new_delivery_count,
                                    entity_path.as_str(),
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

    /// Reads the persisted opaque state blob for `session_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn get_session_state(
        &self,
        entity_path: EntityName,
        session_id: String,
    ) -> Result<Option<Vec<u8>>, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<Option<Vec<u8>>, ServiceBusError> {
                let state: Option<Option<Vec<u8>>> = tx
                    .query_row(
                        "SELECT state_blob FROM sessions WHERE entity_path = ?1 AND session_id = ?2",
                        params![entity_path.as_str(), session_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                Ok(state.flatten())
            })
            .await
            .map_err(store_err)?
    }

    /// Sets or clears the opaque state blob for `session_id`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn set_session_state(
        &self,
        entity_path: EntityName,
        session_id: String,
        state: Option<Vec<u8>>,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                tx.execute(
                    "INSERT INTO sessions (entity_path, session_id, state_blob, updated_at_ms)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(entity_path, session_id)
                     DO UPDATE SET state_blob = excluded.state_blob,
                                   updated_at_ms = excluded.updated_at_ms",
                    params![entity_path.as_str(), session_id, state, now_ms],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Renews the lock for `session_id`, returning the new expiration timestamp in Unix ms.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::SessionLockLost`] if no active session lock exists.
    pub async fn renew_session_lock(
        &self,
        entity_path: EntityName,
        session_id: String,
    ) -> Result<i64, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<i64, ServiceBusError> {
                let settings = load_entity_settings(tx, entity_path.as_str())?;
                let new_until = now_ms.saturating_add(settings.lock_duration_ms);
                let updated = tx
                    .execute(
                        "UPDATE sessions
                         SET locked_until_ms = ?1, updated_at_ms = ?2
                         WHERE entity_path = ?3 AND session_id = ?4
                           AND locked_by IS NOT NULL AND locked_until_ms > ?5",
                        params![new_until, now_ms, entity_path.as_str(), session_id, now_ms],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::SessionLockLost(session_id));
                }
                Ok(new_until)
            })
            .await
            .map_err(store_err)?
    }

    /// Lists distinct active session IDs for `entity_path` (supporting `$management` `get-message-sessions`).
    pub async fn list_sessions(
        &self,
        entity_path: EntityName,
        skip: usize,
        top: usize,
    ) -> Result<Vec<String>, ServiceBusError> {
        let limit = i64::try_from(top).unwrap_or(100);
        let offset = i64::try_from(skip).unwrap_or(0);
        self.store
            .read(move |tx| -> Result<Vec<String>, ServiceBusError> {
                let mut stmt = tx
                    .prepare(
                        "SELECT session_id FROM (
                            SELECT session_id FROM sessions WHERE entity_path = ?1
                            UNION
                            SELECT DISTINCT session_id FROM messages
                            WHERE entity_path = ?1 AND session_id IS NOT NULL
                         )
                         ORDER BY session_id ASC
                         LIMIT ?2 OFFSET ?3",
                    )
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map(params![entity_path.as_str(), limit, offset], |r| {
                        r.get::<_, String>(0)
                    })
                    .map_err(sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    out.push(row.map_err(sql_err)?);
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }
}
