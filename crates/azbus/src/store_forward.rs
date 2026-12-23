//! Bounded auto-forwarding (`forward_to`, `forward_dead_lettered_messages_to`) and
//! `$transferdeadletterqueue` fallback with Azure Service Bus's 4-hop limit.

use crate::store::{large_body_at, sql_err};
use crate::store_topics::publish_to_topic_tx;
use crate::wire::{LargeBody, NewMessage, PropertyValue, SequenceNumber, ServiceBusError};
use azuniverse_store::rusqlite::{OptionalExtension as _, Transaction, params};
use std::collections::BTreeMap;

/// Maximum auto-forwarding hops matching Azure Service Bus (cycles route to `$transferdeadletterqueue`).
pub const MAX_AUTO_FORWARD_HOPS: u8 = 4;

/// Delivers one message to a queue or topic, following `forward_to` up to `hops_remaining` hops.
///
/// If a forwarding destination is missing or `hops_remaining` reaches `0`, the message is stored in
/// `source_for_transfer_dlq`'s `$transferdeadletterqueue` (`sub_queue = 'transfer_dlq'`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn deliver_to_destination_tx(
    tx: &Transaction<'_>,
    dest_name: &str,
    source_for_transfer_dlq: &str,
    msg: &NewMessage,
    now_ms: i64,
    hops_remaining: u8,
    dlq_info: Option<(&str, &str)>,
) -> Result<Option<SequenceNumber>, ServiceBusError> {
    if hops_remaining == 0 {
        let seq = insert_transfer_dlq(
            tx,
            source_for_transfer_dlq,
            msg,
            now_ms,
            "TransferHopCountExceeded",
            "Auto-forward hop limit (4) exceeded.",
        )?;
        return Ok(Some(seq));
    }

    // 1. Check if destination is a queue.
    let queue_row: Option<(i64, i64, Option<String>)> = tx
        .query_row(
            "SELECT default_ttl_ms, next_sequence_number, forward_to FROM queues WHERE name = ?1",
            params![dest_name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(sql_err)?;

    if let Some((default_ttl_ms, next_seq, forward_to)) = queue_row {
        if let Some(next_dest) = forward_to {
            return deliver_to_destination_tx(
                tx,
                &next_dest,
                dest_name,
                msg,
                now_ms,
                hops_remaining - 1,
                dlq_info,
            );
        }
        let seq = next_seq;
        insert_message_row(
            tx,
            dest_name,
            "main",
            seq,
            msg,
            now_ms,
            default_ttl_ms,
            dlq_info,
        )?;
        tx.execute(
            "UPDATE queues SET next_sequence_number = ?1 WHERE name = ?2",
            params![seq.saturating_add(1), dest_name],
        )
        .map_err(sql_err)?;
        return Ok(Some(SequenceNumber(seq)));
    }

    // 2. Check if destination is a topic.
    let is_topic: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM topics WHERE name = ?1",
            params![dest_name],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql_err)?;
    if is_topic.is_some() {
        let seqs = publish_to_topic_tx(
            tx,
            dest_name,
            std::slice::from_ref(msg),
            now_ms,
            hops_remaining - 1,
        )?;
        return Ok(seqs.into_iter().next());
    }

    // 3. Missing forwarding destination -> source entity's `$transferdeadletterqueue`.
    let seq = insert_transfer_dlq(
        tx,
        source_for_transfer_dlq,
        msg,
        now_ms,
        "TransferDestinationNotFound",
        &format!("Auto-forward destination `{dest_name}` was not found."),
    )?;
    Ok(Some(seq))
}

/// Moves a message from `entity_path`'s `main` sub-queue to either its `forward_dead_lettered_messages_to`
/// target (preserving `reason` and `description`) or its local `$deadletterqueue` (`sub_queue = 'dlq'`).
pub(crate) fn move_or_forward_dlq_tx(
    tx: &Transaction<'_>,
    entity_path: &str,
    seq: i64,
    reason: &str,
    description: &str,
    now_ms: i64,
) -> Result<(), ServiceBusError> {
    let forward_dlq: Option<String> = lookup_forward_dlq(tx, entity_path)?;
    let Some(dest) = forward_dlq else {
        tx.execute(
            "UPDATE messages
             SET sub_queue = 'dlq', state = 'active', lock_token = NULL, locked_until_ms = NULL,
                 dead_letter_reason = ?1, dead_letter_description = ?2
             WHERE entity_path = ?3 AND sub_queue = 'main' AND sequence_number = ?4",
            params![reason, description, entity_path, seq],
        )
        .map_err(sql_err)?;
        return Ok(());
    };

    struct ForwardedRow {
        message_id: Option<String>,
        correlation_id: Option<String>,
        session_id: Option<String>,
        partition_key: Option<String>,
        content_type: Option<String>,
        subject: Option<String>,
        to: Option<String>,
        reply_to: Option<String>,
        reply_to_session_id: Option<String>,
        props_json: String,
        body: Vec<u8>,
        large_body: Option<LargeBody>,
    }

    let row: Option<ForwardedRow> = tx
        .query_row(
            "SELECT message_id, correlation_id, session_id, partition_key, content_type,
                    subject, to_addr, reply_to, reply_to_session_id, application_properties, body,
                    large_body_id, large_body_size
             FROM messages
             WHERE entity_path = ?1 AND sub_queue = 'main' AND sequence_number = ?2",
            params![entity_path, seq],
            |r| {
                Ok(ForwardedRow {
                    message_id: r.get(0)?,
                    correlation_id: r.get(1)?,
                    session_id: r.get(2)?,
                    partition_key: r.get(3)?,
                    content_type: r.get(4)?,
                    subject: r.get(5)?,
                    to: r.get(6)?,
                    reply_to: r.get(7)?,
                    reply_to_session_id: r.get(8)?,
                    props_json: r.get(9)?,
                    body: r.get(10)?,
                    large_body: large_body_at(r, 11)?,
                })
            },
        )
        .optional()
        .map_err(sql_err)?;
    let Some(row) = row else {
        return Ok(());
    };

    let mut props: BTreeMap<String, PropertyValue> =
        serde_json::from_str(&row.props_json).unwrap_or_default();
    props.insert(
        "DeadLetterReason".to_owned(),
        PropertyValue::String(reason.to_owned()),
    );
    props.insert(
        "DeadLetterErrorDescription".to_owned(),
        PropertyValue::String(description.to_owned()),
    );
    let forwarded = NewMessage {
        message_id: row.message_id,
        correlation_id: row.correlation_id,
        session_id: row.session_id,
        partition_key: row.partition_key,
        content_type: row.content_type,
        subject: row.subject,
        to: row.to,
        reply_to: row.reply_to,
        reply_to_session_id: row.reply_to_session_id,
        ttl_ms: None,
        scheduled_enqueue_ms: None,
        application_properties: props,
        body: row.body,
        large_body: row.large_body,
    };
    let _ = deliver_to_destination_tx(
        tx,
        &dest,
        entity_path,
        &forwarded,
        now_ms,
        MAX_AUTO_FORWARD_HOPS,
        Some((reason, description)),
    )?;
    // Last, because the new message may share its large body with this one.
    tx.execute(
        "DELETE FROM messages WHERE entity_path = ?1 AND sub_queue = 'main' AND sequence_number = ?2",
        params![entity_path, seq],
    )
    .map_err(sql_err)?;
    Ok(())
}

fn lookup_forward_dlq(
    tx: &Transaction<'_>,
    entity_path: &str,
) -> Result<Option<String>, ServiceBusError> {
    if let Some(opt) = tx
        .query_row(
            "SELECT forward_dead_lettered_messages_to FROM queues WHERE name = ?1",
            params![entity_path],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(sql_err)?
    {
        return Ok(opt);
    }
    if let Some(opt) = tx
        .query_row(
            "SELECT forward_dead_lettered_messages_to FROM subscriptions WHERE entity_path = ?1",
            params![entity_path],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(sql_err)?
    {
        return Ok(opt);
    }
    Ok(None)
}

fn insert_transfer_dlq(
    tx: &Transaction<'_>,
    source_entity: &str,
    msg: &NewMessage,
    now_ms: i64,
    reason: &str,
    description: &str,
) -> Result<SequenceNumber, ServiceBusError> {
    let seq = allocate_entity_seq(tx, source_entity)?;
    insert_message_row(
        tx,
        source_entity,
        "transfer_dlq",
        seq,
        msg,
        now_ms,
        14 * 24 * 60 * 60 * 1_000,
        Some((reason, description)),
    )?;
    Ok(SequenceNumber(seq))
}

fn allocate_entity_seq(tx: &Transaction<'_>, entity_path: &str) -> Result<i64, ServiceBusError> {
    if let Some(next_seq) = tx
        .query_row(
            "SELECT next_sequence_number FROM queues WHERE name = ?1",
            params![entity_path],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .map_err(sql_err)?
    {
        tx.execute(
            "UPDATE queues SET next_sequence_number = ?1 WHERE name = ?2",
            params![next_seq.saturating_add(1), entity_path],
        )
        .map_err(sql_err)?;
        return Ok(next_seq);
    }
    if let Some(next_seq) = tx
        .query_row(
            "SELECT next_sequence_number FROM subscriptions WHERE entity_path = ?1",
            params![entity_path],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .map_err(sql_err)?
    {
        tx.execute(
            "UPDATE subscriptions SET next_sequence_number = ?1 WHERE entity_path = ?2",
            params![next_seq.saturating_add(1), entity_path],
        )
        .map_err(sql_err)?;
        return Ok(next_seq);
    }
    Err(ServiceBusError::EntityNotFound(entity_path.to_owned()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_message_row(
    tx: &Transaction<'_>,
    entity_path: &str,
    sub_queue: &str,
    seq: i64,
    msg: &NewMessage,
    now_ms: i64,
    default_ttl_ms: i64,
    dlq_info: Option<(&str, &str)>,
) -> Result<(), ServiceBusError> {
    let ttl_ms = msg
        .ttl_ms
        .and_then(|v| i64::try_from(v).ok())
        .unwrap_or(default_ttl_ms);
    let is_scheduled = sub_queue == "main" && msg.scheduled_enqueue_ms.is_some_and(|t| t > now_ms);
    let state = if is_scheduled { "scheduled" } else { "active" };
    let effective_enqueue = if is_scheduled {
        msg.scheduled_enqueue_ms.unwrap_or(now_ms)
    } else {
        now_ms
    };
    let expires_at_ms = effective_enqueue.saturating_add(ttl_ms);
    let props_json = serde_json::to_string(&msg.application_properties)
        .map_err(|e| ServiceBusError::Storage(format!("serialize props failed: {e}")))?;
    tx.prepare_cached(
        "INSERT INTO messages (
            entity_path, sub_queue, sequence_number, state,
            delivery_count, enqueued_at_ms, expires_at_ms, scheduled_enqueue_ms,
            message_id, correlation_id, session_id, partition_key,
            content_type, subject, to_addr, reply_to, reply_to_session_id,
            application_properties, body, dead_letter_reason, dead_letter_description,
            large_body_id, large_body_size
         ) VALUES (
            ?1, ?2, ?3, ?4,
            0, ?5, ?6, ?7,
            ?8, ?9, ?10, ?11,
            ?12, ?13, ?14, ?15, ?16,
            ?17, ?18, ?19, ?20, ?21, ?22
         )",
    )
    .map_err(sql_err)?
    .execute(params![
        entity_path,
        sub_queue,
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
        dlq_info.map(|(r, _)| r),
        dlq_info.map(|(_, d)| d),
        msg.large_body.map(|large| large.id),
        msg.large_body
            .map_or(0, |large| i64::try_from(large.size).unwrap_or(i64::MAX)),
    ])
    .map_err(sql_err)?;
    Ok(())
}
