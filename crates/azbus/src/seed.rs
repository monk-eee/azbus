//! Declarative idempotent `azbus.toml` seeding built on `azuniverse-seed`.

use crate::store::BrokerStore;
use crate::wire::{
    CorrelationFilterSpec, DEFAULT_DEDUP_WINDOW_MS, DEFAULT_LOCK_DURATION_MS,
    DEFAULT_MAX_DELIVERY_COUNT, DEFAULT_MESSAGE_TTL_MS, EntityName, PropertyValue, QueueConfig,
    RuleConfig, RuleFilterSpec, SubscriptionConfig, TopicConfig,
};
use azuniverse_clock::parse_duration;
use azuniverse_seed::{DEFAULT_MAX_SEED_FILE_BYTES, load_seed_file, parse_seed_str};
use ohno::{AppError, IntoAppError as _};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

/// Top-level `azbus.toml` seed document.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedDocument {
    #[serde(default)]
    pub namespace: Option<NamespaceSeed>,
    #[serde(default)]
    pub queues: Vec<QueueSeed>,
    #[serde(default)]
    pub topics: Vec<TopicSeed>,
}

/// Optional `[namespace]` metadata in `azbus.toml`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceSeed {
    pub name: Option<String>,
}

/// One `[[queues]]` entry in `azbus.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueSeed {
    pub name: String,
    pub lock_duration: Option<String>,
    pub max_delivery_count: Option<u32>,
    pub default_message_ttl: Option<String>,
    #[serde(default)]
    pub dead_lettering_on_message_expiration: bool,
    #[serde(default)]
    pub requires_session: bool,
    #[serde(default)]
    pub requires_duplicate_detection: bool,
    pub duplicate_detection_history_time_window: Option<String>,
    pub forward_to: Option<String>,
    pub forward_dead_lettered_messages_to: Option<String>,
}

/// One `[[topics]]` entry in `azbus.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicSeed {
    pub name: String,
    pub default_message_ttl: Option<String>,
    #[serde(default)]
    pub requires_duplicate_detection: bool,
    pub duplicate_detection_history_time_window: Option<String>,
    #[serde(default)]
    pub subscriptions: Vec<SubscriptionSeed>,
}

/// One `[[topics.subscriptions]]` entry in `azbus.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionSeed {
    pub name: String,
    pub lock_duration: Option<String>,
    pub max_delivery_count: Option<u32>,
    pub default_message_ttl: Option<String>,
    #[serde(default)]
    pub dead_lettering_on_message_expiration: bool,
    #[serde(default = "default_true")]
    pub dead_lettering_on_filter_evaluation_exceptions: bool,
    #[serde(default)]
    pub requires_session: bool,
    pub forward_to: Option<String>,
    pub forward_dead_lettered_messages_to: Option<String>,
    #[serde(default)]
    pub rules: Vec<RuleSeed>,
}

const fn default_true() -> bool {
    true
}

/// One `[[topics.subscriptions.rules]]` entry in `azbus.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleSeed {
    pub name: String,
    pub sql_filter: Option<String>,
    pub sql_action: Option<String>,
    pub correlation_filter: Option<CorrelationSeed>,
}

/// Optional `correlation_filter` table inside a seeded rule.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorrelationSeed {
    pub content_type: Option<String>,
    pub correlation_id: Option<String>,
    pub message_id: Option<String>,
    pub reply_to: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub session_id: Option<String>,
    pub subject: Option<String>,
    pub to: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

impl QueueSeed {
    /// Parses and validates a seed entry into a domain [`QueueConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] if the queue name or any ISO-8601 duration is invalid.
    pub fn to_queue_config(&self) -> Result<QueueConfig, AppError> {
        let name = EntityName::parse(&self.name).into_app_err("invalid queue name in seed file")?;
        let lock_duration_ms = match &self.lock_duration {
            Some(raw) => duration_ms(raw, "lock_duration")?,
            None => DEFAULT_LOCK_DURATION_MS,
        };
        let default_ttl_ms = match &self.default_message_ttl {
            Some(raw) => duration_ms(raw, "default_message_ttl")?,
            None => DEFAULT_MESSAGE_TTL_MS,
        };
        let forward_to = self
            .forward_to
            .as_deref()
            .map(EntityName::parse)
            .transpose()
            .into_app_err("invalid forward_to entity name in seed file")?;
        let forward_dlq = self
            .forward_dead_lettered_messages_to
            .as_deref()
            .map(EntityName::parse)
            .transpose()
            .into_app_err("invalid forward_dead_lettered_messages_to entity name in seed file")?;
        let dedup_window_ms = match &self.duplicate_detection_history_time_window {
            Some(raw) => duration_ms(raw, "duplicate_detection_history_time_window")?,
            None => DEFAULT_DEDUP_WINDOW_MS,
        };
        Ok(QueueConfig {
            name,
            lock_duration_ms,
            max_delivery_count: self
                .max_delivery_count
                .unwrap_or(DEFAULT_MAX_DELIVERY_COUNT),
            default_ttl_ms,
            dead_letter_on_expiration: self.dead_lettering_on_message_expiration,
            requires_session: self.requires_session,
            requires_duplicate_detection: self.requires_duplicate_detection,
            dedup_window_ms,
            forward_to,
            forward_dead_lettered_messages_to: forward_dlq,
            max_size_mb: crate::wire::DEFAULT_MAX_SIZE_MB,
            auto_delete_on_idle_ms: None,
        })
    }
}

fn duration_ms(raw: &str, field: &str) -> Result<u64, AppError> {
    let dur = parse_duration(raw)
        .into_app_err(format!("invalid ISO-8601 duration for `{field}`: `{raw}`"))?;
    let ms = u64::try_from(dur.as_millis()).unwrap_or(u64::MAX);
    if ms == 0 {
        return Err(ohno::app_err!("`{field}` duration must be positive"));
    }
    Ok(ms)
}

/// Loads `path` through `azuniverse-seed` and applies all queues idempotently to `store`.
///
/// # Errors
///
/// Returns [`AppError`] if the seed file is unreadable, invalid TOML, or fails validation.
pub async fn apply_seed_file(store: &BrokerStore, path: &Path) -> Result<usize, AppError> {
    let doc: SeedDocument = load_seed_file(path, DEFAULT_MAX_SEED_FILE_BYTES)
        .into_app_err("failed to load Azbus seed file")?;
    apply_seed_document(store, &doc).await
}

/// Parses an in-memory TOML seed string and applies it idempotently to `store`.
///
/// # Errors
///
/// Returns [`AppError`] if parsing or validation fails.
pub async fn apply_seed_str(store: &BrokerStore, text: &str) -> Result<usize, AppError> {
    let doc: SeedDocument = parse_seed_str(text).into_app_err("failed to parse Azbus seed TOML")?;
    apply_seed_document(store, &doc).await
}

async fn apply_seed_document(store: &BrokerStore, doc: &SeedDocument) -> Result<usize, AppError> {
    let mut configs = Vec::with_capacity(doc.queues.len());
    for entry in &doc.queues {
        configs.push(entry.to_queue_config()?);
    }
    for cfg in &configs {
        store
            .ensure_queue(cfg.clone())
            .await
            .into_app_err("failed to apply seeded queue")?;
    }

    let mut total = configs.len();
    for topic_seed in &doc.topics {
        let topic_name =
            EntityName::parse(&topic_seed.name).into_app_err("invalid topic name in seed file")?;
        let topic_ttl = match &topic_seed.default_message_ttl {
            Some(raw) => duration_ms(raw, "default_message_ttl")?,
            None => DEFAULT_MESSAGE_TTL_MS,
        };
        let topic_dedup_ms = match &topic_seed.duplicate_detection_history_time_window {
            Some(raw) => duration_ms(raw, "duplicate_detection_history_time_window")?,
            None => DEFAULT_DEDUP_WINDOW_MS,
        };
        store
            .ensure_topic(TopicConfig {
                name: topic_name.clone(),
                default_ttl_ms: topic_ttl,
                requires_duplicate_detection: topic_seed.requires_duplicate_detection,
                dedup_window_ms: topic_dedup_ms,
                max_size_mb: crate::wire::DEFAULT_MAX_SIZE_MB,
                auto_delete_on_idle_ms: None,
            })
            .await
            .into_app_err("failed to apply seeded topic")?;
        total += 1;

        for sub_seed in &topic_seed.subscriptions {
            let sub_name = EntityName::parse(&sub_seed.name)
                .into_app_err("invalid subscription name in seed file")?;
            let lock_duration_ms = match &sub_seed.lock_duration {
                Some(raw) => duration_ms(raw, "lock_duration")?,
                None => DEFAULT_LOCK_DURATION_MS,
            };
            let sub_ttl = match &sub_seed.default_message_ttl {
                Some(raw) => duration_ms(raw, "default_message_ttl")?,
                None => topic_ttl,
            };
            let with_default = sub_seed.rules.is_empty();
            let sub_forward_to = sub_seed
                .forward_to
                .as_deref()
                .map(EntityName::parse)
                .transpose()
                .into_app_err("invalid subscription forward_to in seed file")?;
            let sub_forward_dlq = sub_seed
                .forward_dead_lettered_messages_to
                .as_deref()
                .map(EntityName::parse)
                .transpose()
                .into_app_err(
                    "invalid subscription forward_dead_lettered_messages_to in seed file",
                )?;
            store
                .ensure_subscription(
                    SubscriptionConfig {
                        topic: topic_name.clone(),
                        name: sub_name.clone(),
                        lock_duration_ms,
                        max_delivery_count: sub_seed
                            .max_delivery_count
                            .unwrap_or(DEFAULT_MAX_DELIVERY_COUNT),
                        default_ttl_ms: sub_ttl,
                        dead_letter_on_expiration: sub_seed.dead_lettering_on_message_expiration,
                        dead_letter_on_filter_exception: sub_seed
                            .dead_lettering_on_filter_evaluation_exceptions,
                        requires_session: sub_seed.requires_session,
                        forward_to: sub_forward_to,
                        forward_dead_lettered_messages_to: sub_forward_dlq,
                        auto_delete_on_idle_ms: None,
                    },
                    with_default,
                )
                .await
                .into_app_err("failed to apply seeded subscription")?;
            total += 1;

            for rule_seed in &sub_seed.rules {
                let filter = if let Some(sql) = &rule_seed.sql_filter {
                    RuleFilterSpec::Sql {
                        expression: sql.clone(),
                    }
                } else if let Some(corr) = &rule_seed.correlation_filter {
                    let props = corr
                        .properties
                        .iter()
                        .map(|(k, v)| (k.clone(), PropertyValue::String(v.clone())))
                        .collect();
                    RuleFilterSpec::Correlation(CorrelationFilterSpec {
                        content_type: corr.content_type.clone(),
                        correlation_id: corr.correlation_id.clone(),
                        message_id: corr.message_id.clone(),
                        reply_to: corr.reply_to.clone(),
                        reply_to_session_id: corr.reply_to_session_id.clone(),
                        session_id: corr.session_id.clone(),
                        subject: corr.subject.clone(),
                        to: corr.to.clone(),
                        properties: props,
                    })
                } else {
                    RuleFilterSpec::True
                };
                store
                    .upsert_rule(
                        topic_name.clone(),
                        sub_name.clone(),
                        RuleConfig {
                            name: rule_seed.name.clone(),
                            filter,
                            action_sql: rule_seed.sql_action.clone(),
                        },
                    )
                    .await
                    .into_app_err("failed to apply seeded subscription rule")?;
            }
        }
    }

    Ok(total)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use azuniverse_clock::{Clock, SystemClock};
    use azuniverse_runtime::boot::{BootOptions, block_on_with};
    use azuniverse_runtime::exec;
    use azuniverse_store::Location;
    use std::sync::Arc;

    #[test]
    fn parses_and_applies_azbus_toml_idempotently() {
        let toml = r#"
[namespace]
name = "local-azbus"

[[queues]]
name = "orders"
lock_duration = "PT30S"
max_delivery_count = 5
default_message_ttl = "PT1H"
dead_lettering_on_message_expiration = true

[[queues]]
name = "notifications"
"#;
        block_on_with(&BootOptions::new("azbus-seed-test"), move |_| async move {
            let clock: Arc<dyn Clock> = Arc::new(SystemClock);
            let store = BrokerStore::open(Location::Memory, clock, exec::spawner())
                .await
                .expect("open store");
            let first = apply_seed_str(&store, toml).await.expect("first apply");
            let second = apply_seed_str(&store, toml).await.expect("second apply");
            assert_eq!(first, 2);
            assert_eq!(second, 2);
            let queues = store.list_queues().await.expect("list queues");
            assert_eq!(queues.len(), 2);
            assert_eq!(queues[0].as_str(), "notifications");
            assert_eq!(queues[1].as_str(), "orders");
        })
        .expect("arty block_on");
    }
}
