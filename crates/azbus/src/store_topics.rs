//! Topic, subscription, rule CRUD, and atomic fan-out delivery on [`BrokerStore`].

use crate::filter::evaluate_rule;
use crate::store::{BrokerStore, sql_err, store_err};
use crate::wire::{
    EntityName, NewMessage, RuleConfig, RuleFilterSpec, SequenceNumber, ServiceBusError,
    SubscriptionConfig, TopicConfig, subscription_storage_path,
};
use azuniverse_store::rusqlite::{OptionalExtension as _, params};

impl BrokerStore {
    /// Creates a topic if it does not already exist (idempotent).
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn ensure_topic(&self, config: TopicConfig) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                tx.execute(
                    "INSERT OR IGNORE INTO topics (name, default_ttl_ms, created_at_ms)
                     VALUES (?1, ?2, ?3)",
                    params![
                        config.name.as_str(),
                        i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                        now_ms,
                    ],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Returns whether a topic with `name` exists.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn topic_exists(&self, name: EntityName) -> Result<bool, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<bool, ServiceBusError> {
                let found: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM topics WHERE name = ?1",
                        params![name.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                Ok(found.is_some())
            })
            .await
            .map_err(store_err)?
    }

    /// Creates a subscription under an existing topic (idempotent), optionally adding `$Default`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the parent topic does not exist.
    pub async fn ensure_subscription(
        &self,
        config: SubscriptionConfig,
        with_default_rule: bool,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let entity_path = config.storage_path();
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let topic_ok: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM topics WHERE name = ?1",
                        params![config.topic.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if topic_ok.is_none() {
                    return Err(ServiceBusError::EntityNotFound(config.topic.to_string()));
                }
                let inserted = tx
                    .execute(
                        "INSERT OR IGNORE INTO subscriptions (
                            entity_path, topic, name, lock_duration_ms, max_delivery_count,
                            default_ttl_ms, dead_letter_on_expiration,
                            dead_letter_on_filter_exception, next_sequence_number, created_at_ms
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9)",
                        params![
                            entity_path.as_str(),
                            config.topic.as_str(),
                            config.name.as_str(),
                            i64::try_from(config.lock_duration_ms).unwrap_or(60_000),
                            i64::from(config.max_delivery_count),
                            i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                            i64::from(config.dead_letter_on_expiration),
                            i64::from(config.dead_letter_on_filter_exception),
                            now_ms,
                        ],
                    )
                    .map_err(sql_err)?;
                if inserted > 0 && with_default_rule {
                    let default_rule = RuleConfig::default_rule();
                    let filter_json = serde_json::to_string(&default_rule.filter)
                        .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                    tx.execute(
                        "INSERT OR IGNORE INTO rules (topic, subscription, name, filter_json, action_sql, created_at_ms)
                         VALUES (?1, ?2, ?3, ?4, NULL, ?5)",
                        params![
                            config.topic.as_str(),
                            config.name.as_str(),
                            default_rule.name,
                            filter_json,
                            now_ms,
                        ],
                    )
                    .map_err(sql_err)?;
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Returns whether a subscription exists under `topic`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn subscription_exists(
        &self,
        topic: EntityName,
        subscription: EntityName,
    ) -> Result<bool, ServiceBusError> {
        let entity_path = subscription_storage_path(&topic, &subscription);
        self.store
            .read(move |tx| -> Result<bool, ServiceBusError> {
                let found: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![entity_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                Ok(found.is_some())
            })
            .await
            .map_err(store_err)?
    }

    /// Returns whether either a queue or subscription exists at `entity_path`.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn receiver_entity_exists(
        &self,
        entity_path: EntityName,
    ) -> Result<bool, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<bool, ServiceBusError> {
                let q: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM queues WHERE name = ?1",
                        params![entity_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if q.is_some() {
                    return Ok(true);
                }
                let s: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![entity_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                Ok(s.is_some())
            })
            .await
            .map_err(store_err)?
    }

    /// Adds or replaces a rule on a subscription.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the subscription does not exist.
    pub async fn upsert_rule(
        &self,
        topic: EntityName,
        subscription: EntityName,
        rule: RuleConfig,
    ) -> Result<(), ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let entity_path = subscription_storage_path(&topic, &subscription);
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let exists: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![entity_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if exists.is_none() {
                    return Err(ServiceBusError::EntityNotFound(entity_path.to_string()));
                }
                let filter_json = serde_json::to_string(&rule.filter)
                    .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                tx.execute(
                    "INSERT INTO rules (topic, subscription, name, filter_json, action_sql, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(topic, subscription, name)
                     DO UPDATE SET filter_json = excluded.filter_json, action_sql = excluded.action_sql",
                    params![
                        topic.as_str(),
                        subscription.as_str(),
                        rule.name,
                        filter_json,
                        rule.action_sql,
                        now_ms,
                    ],
                )
                .map_err(sql_err)?;
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Removes a rule by name from a subscription.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the rule does not exist.
    pub async fn remove_rule(
        &self,
        topic: EntityName,
        subscription: EntityName,
        rule_name: String,
    ) -> Result<(), ServiceBusError> {
        self.store
            .write(move |tx| -> Result<(), ServiceBusError> {
                let deleted = tx
                    .execute(
                        "DELETE FROM rules WHERE topic = ?1 AND subscription = ?2 AND name = ?3",
                        params![topic.as_str(), subscription.as_str(), rule_name],
                    )
                    .map_err(sql_err)?;
                if deleted == 0 {
                    return Err(ServiceBusError::EntityNotFound(rule_name));
                }
                Ok(())
            })
            .await
            .map_err(store_err)?
    }

    /// Lists all rules configured on a subscription in name order.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn list_rules(
        &self,
        topic: EntityName,
        subscription: EntityName,
    ) -> Result<Vec<RuleConfig>, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<Vec<RuleConfig>, ServiceBusError> {
                let mut stmt = tx
                    .prepare(
                        "SELECT name, filter_json, action_sql
                         FROM rules
                         WHERE topic = ?1 AND subscription = ?2
                         ORDER BY name ASC",
                    )
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map(params![topic.as_str(), subscription.as_str()], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, Option<String>>(2)?,
                        ))
                    })
                    .map_err(sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let (name, filter_json, action_sql) = row.map_err(sql_err)?;
                    let filter: RuleFilterSpec = serde_json::from_str(&filter_json)
                        .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                    out.push(RuleConfig {
                        name,
                        filter,
                        action_sql,
                    });
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Atomically publishes messages to `topic`, fanning out independent copies to every matching
    /// subscription after evaluating rules and applying matching SQL rule actions.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the topic does not exist.
    pub async fn publish_to_topic(
        &self,
        topic: EntityName,
        messages: Vec<NewMessage>,
    ) -> Result<Vec<SequenceNumber>, ServiceBusError> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<Vec<SequenceNumber>, ServiceBusError> {
                let topic_ttl: Option<i64> = tx
                    .query_row(
                        "SELECT default_ttl_ms FROM topics WHERE name = ?1",
                        params![topic.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some(topic_default_ttl) = topic_ttl else {
                    return Err(ServiceBusError::EntityNotFound(topic.to_string()));
                };

                // Load all subscriptions for this topic.
                let mut sub_stmt = tx
                    .prepare(
                        "SELECT entity_path, name, default_ttl_ms, dead_letter_on_filter_exception,
                                next_sequence_number
                         FROM subscriptions
                         WHERE topic = ?1
                         ORDER BY name ASC",
                    )
                    .map_err(sql_err)?;
                let subs: Vec<(String, String, i64, bool, i64)> = sub_stmt
                    .query_map(params![topic.as_str()], |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get::<_, i64>(3)? != 0,
                            r.get(4)?,
                        ))
                    })
                    .map_err(sql_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_err)?;
                drop(sub_stmt);

                let mut assigned = Vec::new();
                for (entity_path, sub_name, sub_ttl, dlq_on_filter_err, mut next_seq) in subs {
                    let mut rule_stmt = tx
                        .prepare(
                            "SELECT name, filter_json, action_sql
                             FROM rules
                             WHERE topic = ?1 AND subscription = ?2
                             ORDER BY name ASC",
                        )
                        .map_err(sql_err)?;
                    let rules: Vec<RuleConfig> = rule_stmt
                        .query_map(params![topic.as_str(), sub_name], |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, Option<String>>(2)?,
                            ))
                        })
                        .map_err(sql_err)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(sql_err)?
                        .into_iter()
                        .map(|(name, filter_json, action_sql)| {
                            let filter: RuleFilterSpec = serde_json::from_str(&filter_json)
                                .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                            Ok(RuleConfig {
                                name,
                                filter,
                                action_sql,
                            })
                        })
                        .collect::<Result<Vec<_>, ServiceBusError>>()?;
                    drop(rule_stmt);

                    let effective_default_ttl = sub_ttl.min(topic_default_ttl);
                    for msg in &messages {
                        let mut delivered: Option<NewMessage> = None;
                        let mut filter_error: Option<String> = None;
                        for rule in &rules {
                            match evaluate_rule(rule, msg) {
                                Ok(Some(mutated)) => {
                                    delivered = Some(mutated);
                                    break;
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    filter_error = Some(err.to_string());
                                    break;
                                }
                            }
                        }

                        if let Some(reason_desc) = filter_error {
                            if dlq_on_filter_err {
                                let seq = next_seq;
                                next_seq = next_seq.saturating_add(1);
                                insert_subscription_message(
                                    tx,
                                    &entity_path,
                                    "dlq",
                                    seq,
                                    msg,
                                    now_ms,
                                    effective_default_ttl,
                                    Some(("FilterEvaluationException", &reason_desc)),
                                )?;
                                assigned.push(SequenceNumber(seq));
                            }
                            continue;
                        }

                        if let Some(out_msg) = delivered {
                            let seq = next_seq;
                            next_seq = next_seq.saturating_add(1);
                            insert_subscription_message(
                                tx,
                                &entity_path,
                                "main",
                                seq,
                                &out_msg,
                                now_ms,
                                effective_default_ttl,
                                None,
                            )?;
                            assigned.push(SequenceNumber(seq));
                        }
                    }

                    tx.execute(
                        "UPDATE subscriptions SET next_sequence_number = ?1 WHERE entity_path = ?2",
                        params![next_seq, entity_path],
                    )
                    .map_err(sql_err)?;
                }

                Ok(assigned)
            })
            .await
            .map_err(store_err)?
    }
}

#[allow(clippy::too_many_arguments)]
fn insert_subscription_message(
    tx: &azuniverse_store::rusqlite::Transaction<'_>,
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
    tx.execute(
        "INSERT INTO messages (
            entity_path, sub_queue, sequence_number, state,
            delivery_count, enqueued_at_ms, expires_at_ms, scheduled_enqueue_ms,
            message_id, correlation_id, session_id, partition_key,
            content_type, subject, to_addr, reply_to, reply_to_session_id,
            application_properties, body, dead_letter_reason, dead_letter_description
         ) VALUES (
            ?1, ?2, ?3, ?4,
            0, ?5, ?6, ?7,
            ?8, ?9, ?10, ?11,
            ?12, ?13, ?14, ?15, ?16,
            ?17, ?18, ?19, ?20
         )",
        params![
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
        ],
    )
    .map_err(sql_err)?;
    Ok(())
}
