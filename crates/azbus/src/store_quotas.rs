//! `MaxSizeInMegabytes` (`QuotaExceeded`) enforcement and clock-driven `AutoDeleteOnIdle` sweeps.

use crate::store::{BrokerStore, sql_err, store_err};
use crate::wire::ServiceBusError;
use azuniverse_store::rusqlite::{OptionalExtension as _, Transaction, params};

/// Bytes per megabyte used by Azure Service Bus entity quotas (`1 MiB = 1,048,576 bytes`).
const BYTES_PER_MIB: u64 = 1024 * 1024;

/// Verifies that adding `incoming_bytes` to `queue_name` does not exceed its `max_size_mb` quota,
/// and updates `accessed_at_ms` on the queue.
///
/// # Errors
///
/// Returns [`ServiceBusError::QuotaExceeded`] when the quota would be exceeded.
pub(crate) fn check_queue_quota_and_touch_tx(
    tx: &Transaction<'_>,
    queue_name: &str,
    incoming_bytes: u64,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    let max_mb: Option<i64> = tx
        .prepare_cached("SELECT max_size_mb FROM queues WHERE name = ?1")
        .map_err(sql_err)?
        .query_row(params![queue_name], |r| r.get(0))
        .optional()
        .map_err(sql_err)?;
    let Some(max_mb) = max_mb else {
        return Ok(());
    };
    let limit_bytes = u64::try_from(max_mb)
        .unwrap_or(1024)
        .max(1)
        .saturating_mul(BYTES_PER_MIB);
    let current_bytes: i64 = tx
        .prepare_cached(
            "SELECT (SELECT COALESCE(SUM(LENGTH(body)), 0) FROM messages WHERE entity_path = ?1)
                  + (SELECT COALESCE(SUM(large_body_size), 0)
                     FROM messages INDEXED BY idx_messages_large_body
                     WHERE large_body_id IS NOT NULL AND entity_path = ?1)",
        )
        .map_err(sql_err)?
        .query_row(params![queue_name], |r| r.get(0))
        .map_err(sql_err)?;
    let current = u64::try_from(current_bytes).unwrap_or(0);
    if current.saturating_add(incoming_bytes) > limit_bytes {
        return Err(ServiceBusError::QuotaExceeded(format!(
            "queue `{queue_name}` size ({} + {} bytes) exceeds MaxSizeInMegabytes ({max_mb} MiB)",
            current, incoming_bytes
        )));
    }
    tx.prepare_cached("UPDATE queues SET accessed_at_ms = ?2 WHERE name = ?1")
        .map_err(sql_err)?
        .execute(params![queue_name, now_ms])
        .map_err(sql_err)?;
    Ok(())
}

/// Verifies that adding `incoming_bytes` across subscriptions of `topic_name` does not exceed its
/// `max_size_mb` quota, and updates `accessed_at_ms` on the topic.
///
/// # Errors
///
/// Returns [`ServiceBusError::QuotaExceeded`] when the quota would be exceeded.
pub(crate) fn check_topic_quota_and_touch_tx(
    tx: &Transaction<'_>,
    topic_name: &str,
    incoming_bytes: u64,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    let max_mb: Option<i64> = tx
        .prepare_cached("SELECT max_size_mb FROM topics WHERE name = ?1")
        .map_err(sql_err)?
        .query_row(params![topic_name], |r| r.get(0))
        .optional()
        .map_err(sql_err)?;
    let Some(max_mb) = max_mb else {
        return Ok(());
    };
    let limit_bytes = u64::try_from(max_mb)
        .unwrap_or(1024)
        .max(1)
        .saturating_mul(BYTES_PER_MIB);
    let current_bytes: i64 = tx
        .prepare_cached(
            "SELECT (SELECT COALESCE(SUM(LENGTH(m.body)), 0)
                     FROM messages m
                     JOIN subscriptions s ON s.entity_path = m.entity_path
                     WHERE s.topic = ?1)
                  + (SELECT COALESCE(SUM(large_body_size), 0)
                     FROM messages INDEXED BY idx_messages_large_body
                     WHERE large_body_id IS NOT NULL AND entity_path IN
                        (SELECT entity_path FROM subscriptions WHERE topic = ?1))",
        )
        .map_err(sql_err)?
        .query_row(params![topic_name], |r| r.get(0))
        .map_err(sql_err)?;
    let current = u64::try_from(current_bytes).unwrap_or(0);
    if current.saturating_add(incoming_bytes) > limit_bytes {
        return Err(ServiceBusError::QuotaExceeded(format!(
            "topic `{topic_name}` size ({} + {} bytes) exceeds MaxSizeInMegabytes ({max_mb} MiB)",
            current, incoming_bytes
        )));
    }
    tx.prepare_cached("UPDATE topics SET accessed_at_ms = ?2 WHERE name = ?1")
        .map_err(sql_err)?
        .execute(params![topic_name, now_ms])
        .map_err(sql_err)?;
    Ok(())
}

/// Updates `accessed_at_ms` for a queue or subscription when accessed by a receiver.
pub(crate) fn touch_entity_accessed_tx(
    tx: &Transaction<'_>,
    entity_path: &str,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    if entity_path.contains("/subscriptions/") {
        tx.prepare_cached("UPDATE subscriptions SET accessed_at_ms = ?2 WHERE entity_path = ?1")
            .map_err(sql_err)?
            .execute(params![entity_path, now_ms])
            .map_err(sql_err)?;
    } else {
        tx.prepare_cached("UPDATE queues SET accessed_at_ms = ?2 WHERE name = ?1")
            .map_err(sql_err)?
            .execute(params![entity_path, now_ms])
            .map_err(sql_err)?;
    }
    Ok(())
}

/// Returns whether an entity whose last activity was `last_access_ms` has passed its
/// `auto_delete_on_idle_ms` window at `now_ms`.
pub(crate) fn is_idle_expired(
    auto_delete_ms: Option<i64>,
    created_at_ms: i64,
    accessed_at_ms: i64,
    now_ms: i64,
) -> bool {
    let Some(idle_ms) = auto_delete_ms.filter(|&v| v > 0) else {
        return false;
    };
    let last_active = if accessed_at_ms > 0 {
        accessed_at_ms
    } else {
        created_at_ms
    };
    now_ms >= last_active.saturating_add(idle_ms)
}

impl BrokerStore {
    /// Deletes any queues, subscriptions, and topics whose `AutoDeleteOnIdle` duration has elapsed
    /// according to the injected broker clock, cascading their messages, rules, dedup, and session
    /// rows. Returns the total number of deleted entities.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn sweep_idle_entities(&self) -> Result<usize, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| sweep_idle_entities_tx(tx, now_ms))
            .await
            .map_err(store_err)?
    }
}

pub(crate) fn sweep_idle_entities_tx(
    tx: &Transaction<'_>,
    now_ms: i64,
) -> Result<usize, ServiceBusError> {
    let mut deleted = 0usize;

    // 1. Expired queues.
    let expired_queues: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT name FROM queues
                 WHERE auto_delete_on_idle_ms IS NOT NULL
                   AND auto_delete_on_idle_ms > 0
                   AND (CASE WHEN accessed_at_ms > 0 THEN accessed_at_ms ELSE created_at_ms END)
                       + auto_delete_on_idle_ms <= ?1",
            )
            .map_err(sql_err)?;
        let rows = stmt
            .query_map(params![now_ms], |r| r.get(0))
            .map_err(sql_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sql_err)?
    };
    for name in expired_queues {
        tx.execute("DELETE FROM queues WHERE name = ?1", params![&name])
            .map_err(sql_err)?;
        purge_path(tx, &name)?;
        deleted += 1;
    }

    // 2. Expired subscriptions.
    let expired_subs: Vec<(String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT entity_path, topic, name FROM subscriptions
                 WHERE auto_delete_on_idle_ms IS NOT NULL
                   AND auto_delete_on_idle_ms > 0
                   AND (CASE WHEN accessed_at_ms > 0 THEN accessed_at_ms ELSE created_at_ms END)
                       + auto_delete_on_idle_ms <= ?1",
            )
            .map_err(sql_err)?;
        let rows = stmt
            .query_map(params![now_ms], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(sql_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sql_err)?
    };
    for (path, topic, sub) in expired_subs {
        tx.execute(
            "DELETE FROM subscriptions WHERE entity_path = ?1",
            params![&path],
        )
        .map_err(sql_err)?;
        tx.execute(
            "DELETE FROM rules WHERE topic = ?1 AND subscription = ?2",
            params![&topic, &sub],
        )
        .map_err(sql_err)?;
        purge_path(tx, &path)?;
        deleted += 1;
    }

    // 3. Expired topics (cascade remaining subscriptions & rules).
    let expired_topics: Vec<String> = {
        let mut stmt = tx
            .prepare(
                "SELECT name FROM topics
                 WHERE auto_delete_on_idle_ms IS NOT NULL
                   AND auto_delete_on_idle_ms > 0
                   AND (CASE WHEN accessed_at_ms > 0 THEN accessed_at_ms ELSE created_at_ms END)
                       + auto_delete_on_idle_ms <= ?1",
            )
            .map_err(sql_err)?;
        let rows = stmt
            .query_map(params![now_ms], |r| r.get(0))
            .map_err(sql_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sql_err)?
    };
    for topic in expired_topics {
        let sub_paths: Vec<String> = {
            let mut stmt = tx
                .prepare("SELECT entity_path FROM subscriptions WHERE topic = ?1")
                .map_err(sql_err)?;
            let rows = stmt
                .query_map(params![&topic], |r| r.get(0))
                .map_err(sql_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(sql_err)?
        };
        tx.execute("DELETE FROM rules WHERE topic = ?1", params![&topic])
            .map_err(sql_err)?;
        tx.execute(
            "DELETE FROM subscriptions WHERE topic = ?1",
            params![&topic],
        )
        .map_err(sql_err)?;
        tx.execute("DELETE FROM topics WHERE name = ?1", params![&topic])
            .map_err(sql_err)?;
        purge_path(tx, &topic)?;
        for path in sub_paths {
            purge_path(tx, &path)?;
        }
        deleted += 1;
    }

    Ok(deleted)
}

fn purge_path(tx: &Transaction<'_>, entity_path: &str) -> Result<(), ServiceBusError> {
    tx.execute(
        "DELETE FROM messages WHERE entity_path = ?1",
        params![entity_path],
    )
    .map_err(sql_err)?;
    tx.execute(
        "DELETE FROM dedup_window WHERE entity_path = ?1",
        params![entity_path],
    )
    .map_err(sql_err)?;
    tx.execute(
        "DELETE FROM sessions WHERE entity_path = ?1",
        params![entity_path],
    )
    .map_err(sql_err)?;
    Ok(())
}
