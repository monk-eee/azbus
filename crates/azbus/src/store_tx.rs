//! Atomic multi-entity AMQP local transaction commits on [`BrokerStore`] (ADR-0007).

use crate::store::{BrokerStore, load_entity_settings, sql_err, store_err};
use crate::store_forward::{
    MAX_AUTO_FORWARD_HOPS, deliver_to_destination_tx, insert_message_row, move_or_forward_dlq_tx,
};
use crate::store_sessions::is_duplicate_tx;
use crate::store_topics::publish_to_topic_tx;
use crate::wire::{EntityName, LockToken, NewMessage, ServiceBusError, SubQueue};
use azuniverse_store::rusqlite::{OptionalExtension as _, Transaction, params};

/// One staged operation inside an active AMQP `$coordinator` local transaction.
#[derive(Debug, Clone)]
pub enum StagedTxOp {
    EnqueueQueue {
        queue: EntityName,
        messages: Vec<NewMessage>,
    },
    PublishTopic {
        topic: EntityName,
        messages: Vec<NewMessage>,
    },
    Complete {
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    },
    Abandon {
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    },
    Defer {
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
    },
    DeadLetter {
        queue: EntityName,
        sub_queue: SubQueue,
        lock_token: LockToken,
        reason: String,
        description: String,
    },
}

impl BrokerStore {
    /// Atomically applies every staged operation in `ops` inside a single SQLite write transaction.
    ///
    /// If any operation fails (for example `MessageLockLost` or `EntityNotFound`), SQLite rolls
    /// back the entire transaction so no partial sends or settlements become visible.
    ///
    /// # Errors
    ///
    /// Returns the first [`ServiceBusError`] that caused rollback.
    pub async fn commit_transaction(
        &self,
        mut ops: Vec<StagedTxOp>,
    ) -> Result<(), ServiceBusError> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut bodies = Vec::new();
        for op in &mut ops {
            let (StagedTxOp::EnqueueQueue { messages, .. }
            | StagedTxOp::PublishTopic { messages, .. }) = op
            else {
                continue;
            };
            match self.store_large_bodies(messages).await {
                Ok(stored) => bodies.extend(stored),
                Err(error) => {
                    self.drop_unused_bodies(bodies).await;
                    return Err(error);
                }
            }
        }
        let now_ms = self.clock.now_millis();
        let committed = self
            .store
            .write(move |tx| -> Result<(), ServiceBusError> {
                for op in ops {
                    apply_staged_op(tx, op, now_ms)?;
                }
                Ok(())
            })
            .await
            .map_err(store_err)
            .flatten();
        self.drop_unused_bodies(bodies).await;
        committed
    }
}

fn apply_staged_op(
    tx: &Transaction<'_>,
    op: StagedTxOp,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    match op {
        StagedTxOp::EnqueueQueue { queue, messages } => {
            enqueue_in_tx(tx, &queue, &messages, now_ms)
        }
        StagedTxOp::PublishTopic { topic, messages } => {
            publish_to_topic_tx(tx, topic.as_str(), &messages, now_ms, MAX_AUTO_FORWARD_HOPS)?;
            Ok(())
        }
        StagedTxOp::Complete {
            queue,
            sub_queue,
            lock_token,
        } => {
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
        }
        StagedTxOp::Abandon {
            queue,
            sub_queue,
            lock_token,
        } => {
            let max_delivery = load_entity_settings(tx, queue.as_str())?.max_delivery_count;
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
            let Some((seq, dc)) = found else {
                return Err(ServiceBusError::MessageLockLost(
                    lock_token.to_uuid_string(),
                ));
            };
            if sub_queue == SubQueue::Main && dc >= max_delivery {
                move_or_forward_dlq_tx(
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
        }
        StagedTxOp::Defer {
            queue,
            sub_queue,
            lock_token,
        } => {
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
        }
        StagedTxOp::DeadLetter {
            queue,
            sub_queue,
            lock_token,
            reason,
            description,
        } => {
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
                move_or_forward_dlq_tx(tx, queue.as_str(), seq, &reason, &description, now_ms)?;
            } else {
                tx.execute(
                    "DELETE FROM messages
                     WHERE entity_path = ?1 AND sub_queue = ?2 AND sequence_number = ?3",
                    params![queue.as_str(), sub_queue.as_tag(), seq],
                )
                .map_err(sql_err)?;
            }
            Ok(())
        }
    }
}

fn enqueue_in_tx(
    tx: &Transaction<'_>,
    queue: &EntityName,
    messages: &[NewMessage],
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    struct QueueRow {
        default_ttl_ms: i64,
        next_seq: i64,
        forward_to: Option<String>,
        requires_session: bool,
        requires_dedup: bool,
        dedup_window_ms: i64,
    }
    let meta: Option<QueueRow> = tx
        .query_row(
            "SELECT default_ttl_ms, next_sequence_number, forward_to,
                    requires_session, requires_duplicate_detection, dedup_window_ms
             FROM queues WHERE name = ?1",
            params![queue.as_str()],
            |r| {
                Ok(QueueRow {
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
    let mut next_seq = meta.next_seq;
    for msg in messages {
        if meta.requires_dedup
            && is_duplicate_tx(
                tx,
                queue.as_str(),
                msg.message_id.as_deref(),
                now_ms,
                meta.dedup_window_ms,
            )?
        {
            continue;
        }
        if let Some(dest) = &meta.forward_to {
            let _ = deliver_to_destination_tx(
                tx,
                dest,
                queue.as_str(),
                msg,
                now_ms,
                MAX_AUTO_FORWARD_HOPS,
                None,
            )?;
        } else {
            let seq = next_seq;
            next_seq = next_seq.saturating_add(1);
            insert_message_row(
                tx,
                queue.as_str(),
                "main",
                seq,
                msg,
                now_ms,
                meta.default_ttl_ms,
                None,
            )?;
        }
    }
    tx.execute(
        "UPDATE queues SET next_sequence_number = ?1 WHERE name = ?2",
        params![next_seq, queue.as_str()],
    )
    .map_err(sql_err)?;
    Ok(())
}
