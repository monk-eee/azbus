//! Administrative entity CRUD and runtime property queries for [`BrokerStore`].

use crate::store::{BrokerStore, sql_err, store_err};
use crate::wire::{
    EntityName, QueueConfig, RuleConfig, RuleFilterSpec, ServiceBusError, SubscriptionConfig,
    TopicConfig, subscription_storage_path,
};
use azuniverse_store::rusqlite::{OptionalExtension as _, Transaction, params};

/// Per-subqueue message counts returned in AtomPub `CountDetails`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MessageCountDetails {
    pub active: u64,
    pub dead_letter: u64,
    pub scheduled: u64,
    pub transfer: u64,
    pub transfer_dead_letter: u64,
}

impl MessageCountDetails {
    /// Total messages across active, dead-letter, and scheduled buckets.
    pub const fn total(self) -> u64 {
        self.active + self.dead_letter + self.scheduled
    }
}

/// Persisted queue definition combined with live runtime metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueRecord {
    pub config: QueueConfig,
    pub created_at_ms: i64,
    pub counts: MessageCountDetails,
    pub size_bytes: u64,
}

/// Persisted topic definition combined with live runtime metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicRecord {
    pub config: TopicConfig,
    pub created_at_ms: i64,
    pub subscription_count: u64,
    pub size_bytes: u64,
}

/// Persisted subscription definition combined with live runtime metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionRecord {
    pub config: SubscriptionConfig,
    pub created_at_ms: i64,
    pub counts: MessageCountDetails,
}

/// Persisted subscription rule definition and metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleRecord {
    pub config: RuleConfig,
    pub created_at_ms: i64,
}

impl BrokerStore {
    /// Returns the current broker clock timestamp in Unix milliseconds.
    pub fn now_millis(&self) -> i64 {
        self.clock.now_millis()
    }

    /// Creates a new queue, returning [`ServiceBusError::EntityAlreadyExists`] if a queue or
    /// topic with the same name already exists.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityAlreadyExists`] on conflict or [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn create_queue(&self, config: QueueConfig) -> Result<QueueRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<QueueRecord, ServiceBusError> {
                if entity_name_taken(tx, config.name.as_str())? {
                    return Err(ServiceBusError::EntityAlreadyExists(
                        config.name.to_string(),
                    ));
                }
                tx.execute(
                    "INSERT INTO queues (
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
                Ok(QueueRecord {
                    config,
                    created_at_ms: now_ms,
                    counts: MessageCountDetails::default(),
                    size_bytes: 0,
                })
            })
            .await
            .map_err(store_err)?
    }

    /// Updates mutable properties on an existing queue.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the queue does not exist.
    pub async fn update_queue(&self, config: QueueConfig) -> Result<QueueRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<QueueRecord, ServiceBusError> {
                let updated = tx
                    .execute(
                        "UPDATE queues
                         SET lock_duration_ms = ?2,
                             max_delivery_count = ?3,
                             default_ttl_ms = ?4,
                             dead_letter_on_expiration = ?5,
                             forward_to = ?6,
                             forward_dead_lettered_messages_to = ?7,
                             dedup_window_ms = ?8,
                             max_size_mb = ?9,
                             auto_delete_on_idle_ms = ?10
                         WHERE name = ?1",
                        params![
                            config.name.as_str(),
                            i64::try_from(config.lock_duration_ms).unwrap_or(60_000),
                            i64::from(config.max_delivery_count),
                            i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                            i64::from(config.dead_letter_on_expiration),
                            config.forward_to.as_ref().map(EntityName::as_str),
                            config
                                .forward_dead_lettered_messages_to
                                .as_ref()
                                .map(EntityName::as_str),
                            i64::try_from(config.dedup_window_ms).unwrap_or(600_000),
                            i64::try_from(config.max_size_mb.max(1)).unwrap_or(1024),
                            config
                                .auto_delete_on_idle_ms
                                .and_then(|v| i64::try_from(v).ok()),
                        ],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::EntityNotFound(config.name.to_string()));
                }
                load_queue_record(tx, config.name.as_str(), now_ms)?
                    .ok_or_else(|| ServiceBusError::EntityNotFound(config.name.to_string()))
            })
            .await
            .map_err(store_err)?
    }

    /// Reads one queue with live message counts and byte size.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn get_queue(
        &self,
        name: EntityName,
    ) -> Result<Option<QueueRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .read(move |tx| load_queue_record(tx, name.as_str(), now_ms))
            .await
            .map_err(store_err)?
    }

    /// Lists queues with `$skip` / `$top` pagination and live runtime counts.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn list_queue_records(
        &self,
        skip: usize,
        top: usize,
    ) -> Result<Vec<QueueRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .read(move |tx| -> Result<Vec<QueueRecord>, ServiceBusError> {
                let mut stmt = tx
                    .prepare("SELECT name FROM queues ORDER BY name ASC LIMIT ?1 OFFSET ?2")
                    .map_err(sql_err)?;
                let names: Vec<String> = stmt
                    .query_map(
                        params![
                            i64::try_from(top).unwrap_or(100),
                            i64::try_from(skip).unwrap_or(0)
                        ],
                        |r| r.get(0),
                    )
                    .map_err(sql_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_err)?;
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    if let Some(rec) = load_queue_record(tx, &name, now_ms)? {
                        out.push(rec);
                    }
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Deletes a queue and all its messages, dedup rows, and session locks.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn delete_queue(&self, name: EntityName) -> Result<bool, ServiceBusError> {
        self.store
            .write(move |tx| -> Result<bool, ServiceBusError> {
                let deleted = tx
                    .execute("DELETE FROM queues WHERE name = ?1", params![name.as_str()])
                    .map_err(sql_err)?;
                if deleted == 0 {
                    return Ok(false);
                }
                purge_entity_state(tx, name.as_str())?;
                Ok(true)
            })
            .await
            .map_err(store_err)?
    }

    /// Creates a new topic, returning [`ServiceBusError::EntityAlreadyExists`] on conflict.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityAlreadyExists`] on conflict or [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn create_topic(&self, config: TopicConfig) -> Result<TopicRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<TopicRecord, ServiceBusError> {
                if entity_name_taken(tx, config.name.as_str())? {
                    return Err(ServiceBusError::EntityAlreadyExists(
                        config.name.to_string(),
                    ));
                }
                tx.execute(
                    "INSERT INTO topics (
                        name, default_ttl_ms, created_at_ms,
                        requires_duplicate_detection, dedup_window_ms,
                        max_size_mb, auto_delete_on_idle_ms, accessed_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?3)",
                    params![
                        config.name.as_str(),
                        i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                        now_ms,
                        i64::from(config.requires_duplicate_detection),
                        i64::try_from(config.dedup_window_ms).unwrap_or(600_000),
                        i64::try_from(config.max_size_mb.max(1)).unwrap_or(1024),
                        config
                            .auto_delete_on_idle_ms
                            .and_then(|v| i64::try_from(v).ok()),
                    ],
                )
                .map_err(sql_err)?;
                Ok(TopicRecord {
                    config,
                    created_at_ms: now_ms,
                    subscription_count: 0,
                    size_bytes: 0,
                })
            })
            .await
            .map_err(store_err)?
    }

    /// Updates mutable properties on an existing topic.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the topic does not exist.
    pub async fn update_topic(&self, config: TopicConfig) -> Result<TopicRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .write(move |tx| -> Result<TopicRecord, ServiceBusError> {
                let updated = tx
                    .execute(
                        "UPDATE topics
                         SET default_ttl_ms = ?2, dedup_window_ms = ?3,
                             max_size_mb = ?4, auto_delete_on_idle_ms = ?5
                         WHERE name = ?1",
                        params![
                            config.name.as_str(),
                            i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                            i64::try_from(config.dedup_window_ms).unwrap_or(600_000),
                            i64::try_from(config.max_size_mb.max(1)).unwrap_or(1024),
                            config
                                .auto_delete_on_idle_ms
                                .and_then(|v| i64::try_from(v).ok()),
                        ],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::EntityNotFound(config.name.to_string()));
                }
                load_topic_record(tx, config.name.as_str(), now_ms)?
                    .ok_or_else(|| ServiceBusError::EntityNotFound(config.name.to_string()))
            })
            .await
            .map_err(store_err)?
    }

    /// Reads one topic with subscription count and byte size.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn get_topic(
        &self,
        name: EntityName,
    ) -> Result<Option<TopicRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .read(move |tx| load_topic_record(tx, name.as_str(), now_ms))
            .await
            .map_err(store_err)?
    }

    /// Lists topics with `$skip` / `$top` pagination.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn list_topic_records(
        &self,
        skip: usize,
        top: usize,
    ) -> Result<Vec<TopicRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .read(move |tx| -> Result<Vec<TopicRecord>, ServiceBusError> {
                let mut stmt = tx
                    .prepare("SELECT name FROM topics ORDER BY name ASC LIMIT ?1 OFFSET ?2")
                    .map_err(sql_err)?;
                let names: Vec<String> = stmt
                    .query_map(
                        params![
                            i64::try_from(top).unwrap_or(100),
                            i64::try_from(skip).unwrap_or(0)
                        ],
                        |r| r.get(0),
                    )
                    .map_err(sql_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_err)?;
                let mut out = Vec::with_capacity(names.len());
                for name in names {
                    if let Some(rec) = load_topic_record(tx, &name, now_ms)? {
                        out.push(rec);
                    }
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Deletes a topic and cascades deletion of its subscriptions, rules, messages, and sessions.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn delete_topic(&self, name: EntityName) -> Result<bool, ServiceBusError> {
        self.store
            .write(move |tx| -> Result<bool, ServiceBusError> {
                let deleted = tx
                    .execute("DELETE FROM topics WHERE name = ?1", params![name.as_str()])
                    .map_err(sql_err)?;
                if deleted == 0 {
                    return Ok(false);
                }
                let mut stmt = tx
                    .prepare("SELECT entity_path FROM subscriptions WHERE topic = ?1")
                    .map_err(sql_err)?;
                let sub_paths: Vec<String> = stmt
                    .query_map(params![name.as_str()], |r| r.get(0))
                    .map_err(sql_err)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(sql_err)?;
                drop(stmt);
                tx.execute("DELETE FROM rules WHERE topic = ?1", params![name.as_str()])
                    .map_err(sql_err)?;
                tx.execute(
                    "DELETE FROM subscriptions WHERE topic = ?1",
                    params![name.as_str()],
                )
                .map_err(sql_err)?;
                purge_entity_state(tx, name.as_str())?;
                for path in sub_paths {
                    purge_entity_state(tx, &path)?;
                }
                Ok(true)
            })
            .await
            .map_err(store_err)?
    }

    /// Creates a new subscription under an existing topic with its `$Default` rule.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the topic does not exist, or
    /// [`ServiceBusError::EntityAlreadyExists`] on conflict.
    pub async fn create_subscription(
        &self,
        config: SubscriptionConfig,
        default_rule: Option<RuleConfig>,
    ) -> Result<SubscriptionRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let entity_path = config.storage_path();
        self.store
            .write(move |tx| -> Result<SubscriptionRecord, ServiceBusError> {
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
                let exists: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![entity_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if exists.is_some() {
                    return Err(ServiceBusError::EntityAlreadyExists(
                        entity_path.to_string(),
                    ));
                }
                tx.execute(
                    "INSERT INTO subscriptions (
                        entity_path, topic, name, lock_duration_ms, max_delivery_count,
                        default_ttl_ms, dead_letter_on_expiration,
                        dead_letter_on_filter_exception, next_sequence_number, created_at_ms,
                        forward_to, forward_dead_lettered_messages_to, requires_session,
                        auto_delete_on_idle_ms, accessed_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?10, ?11, ?12, ?13, ?9)",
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
                        config.forward_to.as_ref().map(EntityName::as_str),
                        config
                            .forward_dead_lettered_messages_to
                            .as_ref()
                            .map(EntityName::as_str),
                        i64::from(config.requires_session),
                        config
                            .auto_delete_on_idle_ms
                            .and_then(|v| i64::try_from(v).ok()),
                    ],
                )
                .map_err(sql_err)?;
                let rule = default_rule.unwrap_or_else(RuleConfig::default_rule);
                let filter_json = serde_json::to_string(&rule.filter)
                    .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                tx.execute(
                    "INSERT INTO rules (topic, subscription, name, filter_json, action_sql, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        config.topic.as_str(),
                        config.name.as_str(),
                        rule.name,
                        filter_json,
                        rule.action_sql,
                        now_ms,
                    ],
                )
                .map_err(sql_err)?;
                Ok(SubscriptionRecord {
                    config,
                    created_at_ms: now_ms,
                    counts: MessageCountDetails::default(),
                })
            })
            .await
            .map_err(store_err)?
    }

    /// Updates mutable properties on an existing subscription.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the subscription does not exist.
    pub async fn update_subscription(
        &self,
        config: SubscriptionConfig,
    ) -> Result<SubscriptionRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let entity_path = config.storage_path();
        self.store
            .write(move |tx| -> Result<SubscriptionRecord, ServiceBusError> {
                let updated = tx
                    .execute(
                        "UPDATE subscriptions
                         SET lock_duration_ms = ?2,
                             max_delivery_count = ?3,
                             default_ttl_ms = ?4,
                             dead_letter_on_expiration = ?5,
                             dead_letter_on_filter_exception = ?6,
                             forward_to = ?7,
                             forward_dead_lettered_messages_to = ?8,
                             auto_delete_on_idle_ms = ?9
                         WHERE entity_path = ?1",
                        params![
                            entity_path.as_str(),
                            i64::try_from(config.lock_duration_ms).unwrap_or(60_000),
                            i64::from(config.max_delivery_count),
                            i64::try_from(config.default_ttl_ms).unwrap_or(i64::MAX),
                            i64::from(config.dead_letter_on_expiration),
                            i64::from(config.dead_letter_on_filter_exception),
                            config.forward_to.as_ref().map(EntityName::as_str),
                            config
                                .forward_dead_lettered_messages_to
                                .as_ref()
                                .map(EntityName::as_str),
                            config
                                .auto_delete_on_idle_ms
                                .and_then(|v| i64::try_from(v).ok()),
                        ],
                    )
                    .map_err(sql_err)?;
                if updated == 0 {
                    return Err(ServiceBusError::EntityNotFound(entity_path.to_string()));
                }
                load_subscription_record(tx, entity_path.as_str(), now_ms)?
                    .ok_or_else(|| ServiceBusError::EntityNotFound(entity_path.to_string()))
            })
            .await
            .map_err(store_err)?
    }

    /// Reads one subscription with live runtime message counts.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn get_subscription(
        &self,
        topic: EntityName,
        name: EntityName,
    ) -> Result<Option<SubscriptionRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let path = subscription_storage_path(&topic, &name);
        self.store
            .read(move |tx| load_subscription_record(tx, path.as_str(), now_ms))
            .await
            .map_err(store_err)?
    }

    /// Lists subscriptions under a topic with `$skip` / `$top` pagination.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the topic does not exist.
    pub async fn list_subscription_records(
        &self,
        topic: EntityName,
        skip: usize,
        top: usize,
    ) -> Result<Vec<SubscriptionRecord>, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        self.store
            .read(
                move |tx| -> Result<Vec<SubscriptionRecord>, ServiceBusError> {
                    let topic_ok: Option<i64> = tx
                        .query_row(
                            "SELECT 1 FROM topics WHERE name = ?1",
                            params![topic.as_str()],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(sql_err)?;
                    if topic_ok.is_none() {
                        return Err(ServiceBusError::EntityNotFound(topic.to_string()));
                    }
                    let mut stmt = tx
                        .prepare(
                            "SELECT entity_path FROM subscriptions
                         WHERE topic = ?1 ORDER BY name ASC LIMIT ?2 OFFSET ?3",
                        )
                        .map_err(sql_err)?;
                    let paths: Vec<String> = stmt
                        .query_map(
                            params![
                                topic.as_str(),
                                i64::try_from(top).unwrap_or(100),
                                i64::try_from(skip).unwrap_or(0),
                            ],
                            |r| r.get(0),
                        )
                        .map_err(sql_err)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(sql_err)?;
                    let mut out = Vec::with_capacity(paths.len());
                    for path in paths {
                        if let Some(rec) = load_subscription_record(tx, &path, now_ms)? {
                            out.push(rec);
                        }
                    }
                    Ok(out)
                },
            )
            .await
            .map_err(store_err)?
    }

    /// Deletes a subscription and its rules, messages, and sessions.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn delete_subscription(
        &self,
        topic: EntityName,
        name: EntityName,
    ) -> Result<bool, ServiceBusError> {
        let path = subscription_storage_path(&topic, &name);
        self.store
            .write(move |tx| -> Result<bool, ServiceBusError> {
                let deleted = tx
                    .execute(
                        "DELETE FROM subscriptions WHERE entity_path = ?1",
                        params![path.as_str()],
                    )
                    .map_err(sql_err)?;
                if deleted == 0 {
                    return Ok(false);
                }
                tx.execute(
                    "DELETE FROM rules WHERE topic = ?1 AND subscription = ?2",
                    params![topic.as_str(), name.as_str()],
                )
                .map_err(sql_err)?;
                purge_entity_state(tx, path.as_str())?;
                Ok(true)
            })
            .await
            .map_err(store_err)?
    }

    /// Reads one rule under a topic subscription.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::Storage`] on SQLite failure.
    pub async fn get_rule(
        &self,
        topic: EntityName,
        subscription: EntityName,
        name: String,
    ) -> Result<Option<RuleRecord>, ServiceBusError> {
        self.store
            .read(move |tx| -> Result<Option<RuleRecord>, ServiceBusError> {
                let row: Option<(String, Option<String>, i64)> = tx
                    .query_row(
                        "SELECT filter_json, action_sql, created_at_ms
                         FROM rules
                         WHERE topic = ?1 AND subscription = ?2 AND name = ?3",
                        params![topic.as_str(), subscription.as_str(), name],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(sql_err)?;
                let Some((filter_json, action_sql, created_at_ms)) = row else {
                    return Ok(None);
                };
                let filter: RuleFilterSpec = serde_json::from_str(&filter_json)
                    .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                Ok(Some(RuleRecord {
                    config: RuleConfig {
                        name,
                        filter,
                        action_sql,
                    },
                    created_at_ms,
                }))
            })
            .await
            .map_err(store_err)?
    }

    /// Lists rules under a subscription with `$skip` / `$top` pagination.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the subscription does not exist.
    pub async fn list_rule_records(
        &self,
        topic: EntityName,
        subscription: EntityName,
        skip: usize,
        top: usize,
    ) -> Result<Vec<RuleRecord>, ServiceBusError> {
        let sub_path = subscription_storage_path(&topic, &subscription);
        self.store
            .read(move |tx| -> Result<Vec<RuleRecord>, ServiceBusError> {
                let sub_ok: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![sub_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if sub_ok.is_none() {
                    return Err(ServiceBusError::EntityNotFound(sub_path.to_string()));
                }
                let mut stmt = tx
                    .prepare(
                        "SELECT name, filter_json, action_sql, created_at_ms
                         FROM rules
                         WHERE topic = ?1 AND subscription = ?2
                         ORDER BY name ASC LIMIT ?3 OFFSET ?4",
                    )
                    .map_err(sql_err)?;
                let rows = stmt
                    .query_map(
                        params![
                            topic.as_str(),
                            subscription.as_str(),
                            i64::try_from(top).unwrap_or(100),
                            i64::try_from(skip).unwrap_or(0),
                        ],
                        |r| {
                            Ok((
                                r.get::<_, String>(0)?,
                                r.get::<_, String>(1)?,
                                r.get::<_, Option<String>>(2)?,
                                r.get::<_, i64>(3)?,
                            ))
                        },
                    )
                    .map_err(sql_err)?;
                let mut out = Vec::new();
                for row in rows {
                    let (name, filter_json, action_sql, created_at_ms) = row.map_err(sql_err)?;
                    let filter: RuleFilterSpec = serde_json::from_str(&filter_json)
                        .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
                    out.push(RuleRecord {
                        config: RuleConfig {
                            name,
                            filter,
                            action_sql,
                        },
                        created_at_ms,
                    });
                }
                Ok(out)
            })
            .await
            .map_err(store_err)?
    }

    /// Creates a new rule under a subscription, returning [`ServiceBusError::EntityAlreadyExists`] on conflict.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceBusError::EntityNotFound`] if the subscription does not exist, or
    /// [`ServiceBusError::EntityAlreadyExists`] if a rule with the same name already exists.
    pub async fn create_rule(
        &self,
        topic: EntityName,
        subscription: EntityName,
        rule: RuleConfig,
    ) -> Result<RuleRecord, ServiceBusError> {
        let now_ms = self.clock.now_millis();
        let sub_path = subscription_storage_path(&topic, &subscription);
        let filter_json = serde_json::to_string(&rule.filter)
            .map_err(|e| ServiceBusError::Storage(e.to_string()))?;
        self.store
            .write(move |tx| -> Result<RuleRecord, ServiceBusError> {
                let sub_ok: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM subscriptions WHERE entity_path = ?1",
                        params![sub_path.as_str()],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if sub_ok.is_none() {
                    return Err(ServiceBusError::EntityNotFound(sub_path.to_string()));
                }
                let exists: Option<i64> = tx
                    .query_row(
                        "SELECT 1 FROM rules WHERE topic = ?1 AND subscription = ?2 AND name = ?3",
                        params![topic.as_str(), subscription.as_str(), &rule.name],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_err)?;
                if exists.is_some() {
                    return Err(ServiceBusError::EntityAlreadyExists(format!(
                        "{}/rules/{}",
                        sub_path.as_str(),
                        rule.name
                    )));
                }
                tx.execute(
                    "INSERT INTO rules (topic, subscription, name, filter_json, action_sql, created_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        topic.as_str(),
                        subscription.as_str(),
                        &rule.name,
                        filter_json,
                        &rule.action_sql,
                        now_ms,
                    ],
                )
                .map_err(sql_err)?;
                Ok(RuleRecord {
                    config: rule,
                    created_at_ms: now_ms,
                })
            })
            .await
            .map_err(store_err)?
    }
}

fn entity_name_taken(tx: &Transaction<'_>, name: &str) -> Result<bool, ServiceBusError> {
    let q: Option<i64> = tx
        .query_row("SELECT 1 FROM queues WHERE name = ?1", params![name], |r| {
            r.get(0)
        })
        .optional()
        .map_err(sql_err)?;
    if q.is_some() {
        return Ok(true);
    }
    let t: Option<i64> = tx
        .query_row("SELECT 1 FROM topics WHERE name = ?1", params![name], |r| {
            r.get(0)
        })
        .optional()
        .map_err(sql_err)?;
    Ok(t.is_some())
}

fn purge_entity_state(tx: &Transaction<'_>, entity_path: &str) -> Result<(), ServiceBusError> {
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

fn load_counts_and_size(
    tx: &Transaction<'_>,
    entity_path: &str,
    now_ms: i64,
) -> Result<(MessageCountDetails, u64), ServiceBusError> {
    let mut counts = MessageCountDetails::default();
    let mut size_bytes: u64 = 0;
    let mut stmt = tx
        .prepare(
            "SELECT sub_queue, state, scheduled_enqueue_ms, expires_at_ms,
                    LENGTH(body) + large_body_size
             FROM messages WHERE entity_path = ?1",
        )
        .map_err(sql_err)?;
    let rows = stmt
        .query_map(params![entity_path], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .map_err(sql_err)?;
    for row in rows {
        let (sub_queue, state, scheduled_ms, expires_at_ms, body_len) = row.map_err(sql_err)?;
        if expires_at_ms <= now_ms && sub_queue == "main" {
            continue;
        }
        size_bytes = size_bytes.saturating_add(u64::try_from(body_len).unwrap_or(0));
        match sub_queue.as_str() {
            "dlq" => counts.dead_letter += 1,
            "transfer_dlq" => counts.transfer_dead_letter += 1,
            _ => {
                if state == "scheduled" && scheduled_ms.is_some_and(|t| t > now_ms) {
                    counts.scheduled += 1;
                } else {
                    counts.active += 1;
                }
            }
        }
    }
    Ok((counts, size_bytes))
}

fn load_queue_record(
    tx: &Transaction<'_>,
    name: &str,
    now_ms: i64,
) -> Result<Option<QueueRecord>, ServiceBusError> {
    type Row = (
        String,
        i64,
        i64,
        i64,
        i64,
        i64,
        Option<String>,
        Option<String>,
        i64,
        i64,
        i64,
        i64,
        Option<i64>,
        i64,
    );
    let row: Option<Row> = tx
        .query_row(
            "SELECT name, lock_duration_ms, max_delivery_count, default_ttl_ms,
                    dead_letter_on_expiration, created_at_ms,
                    forward_to, forward_dead_lettered_messages_to,
                    requires_session, requires_duplicate_detection, dedup_window_ms,
                    max_size_mb, auto_delete_on_idle_ms, accessed_at_ms
             FROM queues WHERE name = ?1",
            params![name],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                    r.get(11)?,
                    r.get(12)?,
                    r.get(13)?,
                ))
            },
        )
        .optional()
        .map_err(sql_err)?;
    let Some((
        name_raw,
        lock_ms,
        max_delivery,
        ttl_ms,
        dlq_exp,
        created_at_ms,
        forward_to,
        forward_dlq,
        req_session,
        req_dedup,
        dedup_ms,
        max_size_mb,
        auto_delete_ms,
        accessed_at_ms,
    )) = row
    else {
        return Ok(None);
    };
    if crate::store_quotas::is_idle_expired(auto_delete_ms, created_at_ms, accessed_at_ms, now_ms) {
        return Ok(None);
    }
    let (counts, size_bytes) = load_counts_and_size(tx, &name_raw, now_ms)?;
    Ok(Some(QueueRecord {
        config: QueueConfig {
            name: EntityName::parse(&name_raw)?,
            lock_duration_ms: u64::try_from(lock_ms).unwrap_or(60_000),
            max_delivery_count: u32::try_from(max_delivery).unwrap_or(10),
            default_ttl_ms: u64::try_from(ttl_ms).unwrap_or(14 * 86_400_000),
            dead_letter_on_expiration: dlq_exp != 0,
            requires_session: req_session != 0,
            requires_duplicate_detection: req_dedup != 0,
            dedup_window_ms: u64::try_from(dedup_ms).unwrap_or(600_000),
            forward_to: forward_to.as_deref().map(EntityName::parse).transpose()?,
            forward_dead_lettered_messages_to: forward_dlq
                .as_deref()
                .map(EntityName::parse)
                .transpose()?,
            max_size_mb: u64::try_from(max_size_mb).unwrap_or(1024),
            auto_delete_on_idle_ms: auto_delete_ms.and_then(|v| u64::try_from(v).ok()),
        },
        created_at_ms,
        counts,
        size_bytes,
    }))
}

fn load_topic_record(
    tx: &Transaction<'_>,
    name: &str,
    now_ms: i64,
) -> Result<Option<TopicRecord>, ServiceBusError> {
    type Row = (String, i64, i64, i64, i64, i64, Option<i64>, i64);
    let row: Option<Row> = tx
        .query_row(
            "SELECT name, default_ttl_ms, created_at_ms,
                    requires_duplicate_detection, dedup_window_ms,
                    max_size_mb, auto_delete_on_idle_ms, accessed_at_ms
             FROM topics WHERE name = ?1",
            params![name],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                ))
            },
        )
        .optional()
        .map_err(sql_err)?;
    let Some((
        name_raw,
        ttl_ms,
        created_at_ms,
        req_dedup,
        dedup_ms,
        max_size_mb,
        auto_delete_ms,
        accessed_at_ms,
    )) = row
    else {
        return Ok(None);
    };
    if crate::store_quotas::is_idle_expired(auto_delete_ms, created_at_ms, accessed_at_ms, now_ms) {
        return Ok(None);
    }
    let sub_count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM subscriptions WHERE topic = ?1",
            params![&name_raw],
            |r| r.get(0),
        )
        .map_err(sql_err)?;
    let size_bytes: i64 = tx
        .query_row(
            "SELECT COALESCE(SUM(LENGTH(m.body) + m.large_body_size), 0)
             FROM messages m
             JOIN subscriptions s ON s.entity_path = m.entity_path
             WHERE s.topic = ?1",
            params![&name_raw],
            |r| r.get(0),
        )
        .map_err(sql_err)?;
    Ok(Some(TopicRecord {
        config: TopicConfig {
            name: EntityName::parse(&name_raw)?,
            default_ttl_ms: u64::try_from(ttl_ms).unwrap_or(14 * 86_400_000),
            requires_duplicate_detection: req_dedup != 0,
            dedup_window_ms: u64::try_from(dedup_ms).unwrap_or(600_000),
            max_size_mb: u64::try_from(max_size_mb).unwrap_or(1024),
            auto_delete_on_idle_ms: auto_delete_ms.and_then(|v| u64::try_from(v).ok()),
        },
        created_at_ms,
        subscription_count: u64::try_from(sub_count).unwrap_or(0),
        size_bytes: u64::try_from(size_bytes).unwrap_or(0),
    }))
}

fn load_subscription_record(
    tx: &Transaction<'_>,
    entity_path: &str,
    now_ms: i64,
) -> Result<Option<SubscriptionRecord>, ServiceBusError> {
    type Row = (
        String,
        String,
        i64,
        i64,
        i64,
        i64,
        i64,
        i64,
        Option<String>,
        Option<String>,
        i64,
        Option<i64>,
        i64,
    );
    let row: Option<Row> = tx
        .query_row(
            "SELECT topic, name, lock_duration_ms, max_delivery_count, default_ttl_ms,
                    dead_letter_on_expiration, dead_letter_on_filter_exception, created_at_ms,
                    forward_to, forward_dead_lettered_messages_to, requires_session,
                    auto_delete_on_idle_ms, accessed_at_ms
             FROM subscriptions WHERE entity_path = ?1",
            params![entity_path],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                    r.get(11)?,
                    r.get(12)?,
                ))
            },
        )
        .optional()
        .map_err(sql_err)?;
    let Some((
        topic_raw,
        name_raw,
        lock_ms,
        max_delivery,
        ttl_ms,
        dlq_exp,
        dlq_filter,
        created_at_ms,
        forward_to,
        forward_dlq,
        req_session,
        auto_delete_ms,
        accessed_at_ms,
    )) = row
    else {
        return Ok(None);
    };
    if crate::store_quotas::is_idle_expired(auto_delete_ms, created_at_ms, accessed_at_ms, now_ms) {
        return Ok(None);
    }
    let (counts, _) = load_counts_and_size(tx, entity_path, now_ms)?;
    Ok(Some(SubscriptionRecord {
        config: SubscriptionConfig {
            topic: EntityName::parse(&topic_raw)?,
            name: EntityName::parse(&name_raw)?,
            lock_duration_ms: u64::try_from(lock_ms).unwrap_or(60_000),
            max_delivery_count: u32::try_from(max_delivery).unwrap_or(10),
            default_ttl_ms: u64::try_from(ttl_ms).unwrap_or(14 * 86_400_000),
            dead_letter_on_expiration: dlq_exp != 0,
            dead_letter_on_filter_exception: dlq_filter != 0,
            requires_session: req_session != 0,
            forward_to: forward_to.as_deref().map(EntityName::parse).transpose()?,
            forward_dead_lettered_messages_to: forward_dlq
                .as_deref()
                .map(EntityName::parse)
                .transpose()?,
            auto_delete_on_idle_ms: auto_delete_ms.and_then(|v| u64::try_from(v).ok()),
        },
        created_at_ms,
        counts,
    }))
}
