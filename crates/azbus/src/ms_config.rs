//! Importer for Microsoft Azure Service Bus Emulator `Config.json` topology files.

use crate::atompub_xml::parse_iso8601_duration;
use crate::store::BrokerStore;
use crate::wire::{
    CorrelationFilterSpec, EntityName, PropertyValue, QueueConfig, RuleConfig, RuleFilterSpec,
    SubscriptionConfig, TopicConfig,
};
use ohno::{AppError, IntoAppError as _};
use serde::Deserialize;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::path::Path;

/// Maximum size of a `Config.json` file accepted by `--import-ms-config` (4 MiB).
const MAX_MS_CONFIG_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RootConfig {
    user_config: UserConfig,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UserConfig {
    #[serde(default)]
    namespaces: Vec<NamespaceEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct NamespaceEntry {
    #[serde(default)]
    queues: Vec<QueueEntry>,
    #[serde(default)]
    topics: Vec<TopicEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct QueueEntry {
    name: String,
    #[serde(default)]
    properties: QueueProps,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct QueueProps {
    lock_duration: Option<String>,
    max_delivery_count: Option<u32>,
    default_message_time_to_live: Option<String>,
    dead_lettering_on_message_expiration: Option<bool>,
    requires_session: Option<bool>,
    requires_duplicate_detection: Option<bool>,
    duplicate_detection_history_time_window: Option<String>,
    forward_to: Option<String>,
    forward_dead_lettered_messages_to: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TopicEntry {
    name: String,
    #[serde(default)]
    properties: TopicProps,
    #[serde(default)]
    subscriptions: Vec<SubscriptionEntry>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TopicProps {
    default_message_time_to_live: Option<String>,
    requires_duplicate_detection: Option<bool>,
    duplicate_detection_history_time_window: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SubscriptionEntry {
    name: String,
    #[serde(default)]
    properties: SubscriptionProps,
    #[serde(default)]
    rules: Vec<RuleEntry>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SubscriptionProps {
    lock_duration: Option<String>,
    max_delivery_count: Option<u32>,
    default_message_time_to_live: Option<String>,
    dead_lettering_on_message_expiration: Option<bool>,
    dead_lettering_on_filter_evaluation_exceptions: Option<bool>,
    requires_session: Option<bool>,
    forward_to: Option<String>,
    forward_dead_lettered_messages_to: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RuleEntry {
    name: String,
    #[serde(default)]
    properties: RuleProps,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RuleProps {
    filter_type: Option<String>,
    sql_filter: Option<SqlExprObj>,
    correlation_filter: Option<CorrelationObj>,
    action: Option<SqlExprObj>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqlExprObj {
    sql_expression: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CorrelationObj {
    content_type: Option<String>,
    correlation_id: Option<String>,
    label: Option<String>,
    message_id: Option<String>,
    reply_to: Option<String>,
    reply_to_session_id: Option<String>,
    session_id: Option<String>,
    to: Option<String>,
    #[serde(default)]
    properties: BTreeMap<String, JsonValue>,
}

/// Summary counts returned by [`import_ms_config_file`] and [`import_ms_config_str`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ImportSummary {
    pub queues: usize,
    pub topics: usize,
    pub subscriptions: usize,
    pub rules: usize,
}

/// Reads and idempotently imports a Microsoft Service Bus Emulator `Config.json` file.
///
/// # Errors
///
/// Returns [`AppError`] on I/O, size-limit, JSON parsing, or entity validation errors.
pub async fn import_ms_config_file(
    store: &BrokerStore,
    path: &Path,
) -> Result<ImportSummary, AppError> {
    let raw = std::fs::read_to_string(path)
        .into_app_err(format!("failed to read Config.json at {}", path.display()))?;
    if raw.len() > MAX_MS_CONFIG_BYTES {
        return Err(ohno::app_err!(
            "Config.json exceeds 4 MiB safety limit: {}",
            path.display()
        ));
    }
    import_ms_config_str(store, &raw).await
}

/// Parses and idempotently imports a Microsoft Service Bus Emulator `Config.json` payload.
///
/// # Errors
///
/// Returns [`AppError`] on malformed JSON, invalid durations, or invalid entity names.
pub async fn import_ms_config_str(
    store: &BrokerStore,
    json_text: &str,
) -> Result<ImportSummary, AppError> {
    let parsed: RootConfig =
        serde_json::from_str(json_text).into_app_err("invalid Microsoft Config.json schema")?;
    let mut summary = ImportSummary::default();

    for ns in parsed.user_config.namespaces {
        for q in ns.queues {
            let name =
                EntityName::parse(&q.name).into_app_err("invalid queue name in Config.json")?;
            let mut cfg = QueueConfig::new(name);
            if let Some(d) = q
                .properties
                .lock_duration
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                cfg.lock_duration_ms = parse_iso8601_duration(d)
                    .ok_or_else(|| ohno::app_err!("invalid queue LockDuration `{d}`"))?;
            }
            if let Some(m) = q.properties.max_delivery_count {
                cfg.max_delivery_count = m.max(1);
            }
            if let Some(d) = q
                .properties
                .default_message_time_to_live
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                cfg.default_ttl_ms = parse_iso8601_duration(d).ok_or_else(|| {
                    ohno::app_err!("invalid queue DefaultMessageTimeToLive `{d}`")
                })?;
            }
            if let Some(v) = q.properties.dead_lettering_on_message_expiration {
                cfg.dead_letter_on_expiration = v;
            }
            if let Some(v) = q.properties.requires_session {
                cfg.requires_session = v;
            }
            if let Some(v) = q.properties.requires_duplicate_detection {
                cfg.requires_duplicate_detection = v;
            }
            if let Some(d) = q
                .properties
                .duplicate_detection_history_time_window
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                cfg.dedup_window_ms = parse_iso8601_duration(d).ok_or_else(|| {
                    ohno::app_err!("invalid queue DuplicateDetectionHistoryTimeWindow `{d}`")
                })?;
            }
            if let Some(f) = q.properties.forward_to.as_deref().filter(|s| !s.is_empty()) {
                cfg.forward_to =
                    Some(EntityName::parse(f).into_app_err("invalid queue ForwardTo")?);
            }
            if let Some(f) = q
                .properties
                .forward_dead_lettered_messages_to
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                cfg.forward_dead_lettered_messages_to = Some(
                    EntityName::parse(f)
                        .into_app_err("invalid queue ForwardDeadLetteredMessagesTo")?,
                );
            }
            store
                .ensure_queue(cfg)
                .await
                .into_app_err("failed to import queue from Config.json")?;
            summary.queues += 1;
        }

        for t in ns.topics {
            let topic_name =
                EntityName::parse(&t.name).into_app_err("invalid topic name in Config.json")?;
            let mut t_cfg = TopicConfig::new(topic_name.clone());
            if let Some(d) = t
                .properties
                .default_message_time_to_live
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                t_cfg.default_ttl_ms = parse_iso8601_duration(d).ok_or_else(|| {
                    ohno::app_err!("invalid topic DefaultMessageTimeToLive `{d}`")
                })?;
            }
            if let Some(v) = t.properties.requires_duplicate_detection {
                t_cfg.requires_duplicate_detection = v;
            }
            if let Some(d) = t
                .properties
                .duplicate_detection_history_time_window
                .as_deref()
                .filter(|s| !s.is_empty())
            {
                t_cfg.dedup_window_ms = parse_iso8601_duration(d).ok_or_else(|| {
                    ohno::app_err!("invalid topic DuplicateDetectionHistoryTimeWindow `{d}`")
                })?;
            }
            store
                .ensure_topic(t_cfg)
                .await
                .into_app_err("failed to import topic from Config.json")?;
            summary.topics += 1;

            for s in t.subscriptions {
                let sub_name = EntityName::parse(&s.name)
                    .into_app_err("invalid subscription name in Config.json")?;
                let mut s_cfg = SubscriptionConfig::new(topic_name.clone(), sub_name.clone());
                if let Some(d) = s
                    .properties
                    .lock_duration
                    .as_deref()
                    .filter(|v| !v.is_empty())
                {
                    s_cfg.lock_duration_ms = parse_iso8601_duration(d)
                        .ok_or_else(|| ohno::app_err!("invalid subscription LockDuration `{d}`"))?;
                }
                if let Some(m) = s.properties.max_delivery_count {
                    s_cfg.max_delivery_count = m.max(1);
                }
                if let Some(d) = s
                    .properties
                    .default_message_time_to_live
                    .as_deref()
                    .filter(|v| !v.is_empty())
                {
                    s_cfg.default_ttl_ms = parse_iso8601_duration(d).ok_or_else(|| {
                        ohno::app_err!("invalid subscription DefaultMessageTimeToLive `{d}`")
                    })?;
                }
                if let Some(v) = s.properties.dead_lettering_on_message_expiration {
                    s_cfg.dead_letter_on_expiration = v;
                }
                if let Some(v) = s.properties.dead_lettering_on_filter_evaluation_exceptions {
                    s_cfg.dead_letter_on_filter_exception = v;
                }
                if let Some(v) = s.properties.requires_session {
                    s_cfg.requires_session = v;
                }
                if let Some(f) = s.properties.forward_to.as_deref().filter(|v| !v.is_empty()) {
                    s_cfg.forward_to =
                        Some(EntityName::parse(f).into_app_err("invalid subscription ForwardTo")?);
                }
                if let Some(f) = s
                    .properties
                    .forward_dead_lettered_messages_to
                    .as_deref()
                    .filter(|v| !v.is_empty())
                {
                    s_cfg.forward_dead_lettered_messages_to = Some(
                        EntityName::parse(f)
                            .into_app_err("invalid subscription ForwardDeadLetteredMessagesTo")?,
                    );
                }
                let with_default = s.rules.is_empty();
                store
                    .ensure_subscription(s_cfg, with_default)
                    .await
                    .into_app_err("failed to import subscription from Config.json")?;
                summary.subscriptions += 1;

                for r in s.rules {
                    let rule_cfg = convert_rule(r)?;
                    store
                        .upsert_rule(topic_name.clone(), sub_name.clone(), rule_cfg)
                        .await
                        .into_app_err("failed to import rule from Config.json")?;
                    summary.rules += 1;
                }
            }
        }
    }

    Ok(summary)
}

fn convert_rule(entry: RuleEntry) -> Result<RuleConfig, AppError> {
    let kind = entry
        .properties
        .filter_type
        .as_deref()
        .unwrap_or("Sql")
        .to_ascii_lowercase();
    let filter = match kind.as_str() {
        "sql" | "sqlfilter" => {
            let expr = entry
                .properties
                .sql_filter
                .map(|s| s.sql_expression)
                .unwrap_or_else(|| "1=1".to_owned());
            if expr.trim() == "1=1" {
                RuleFilterSpec::True
            } else {
                RuleFilterSpec::Sql { expression: expr }
            }
        }
        "correlation" | "correlationfilter" => {
            let c = entry.properties.correlation_filter.unwrap_or_default();
            let mut props = BTreeMap::new();
            for (k, v) in c.properties {
                props.insert(k, json_to_prop(v));
            }
            RuleFilterSpec::Correlation(CorrelationFilterSpec {
                content_type: c.content_type.filter(|s| !s.is_empty()),
                correlation_id: c.correlation_id.filter(|s| !s.is_empty()),
                message_id: c.message_id.filter(|s| !s.is_empty()),
                reply_to: c.reply_to.filter(|s| !s.is_empty()),
                reply_to_session_id: c.reply_to_session_id.filter(|s| !s.is_empty()),
                session_id: c.session_id.filter(|s| !s.is_empty()),
                subject: c.label.filter(|s| !s.is_empty()),
                to: c.to.filter(|s| !s.is_empty()),
                properties: props,
            })
        }
        "true" | "truefilter" => RuleFilterSpec::True,
        "false" | "falsefilter" => RuleFilterSpec::False,
        other => {
            return Err(ohno::app_err!(
                "unsupported Config.json FilterType `{other}`"
            ));
        }
    };
    let action_sql = entry
        .properties
        .action
        .map(|a| a.sql_expression)
        .filter(|s| !s.trim().is_empty());
    Ok(RuleConfig {
        name: entry.name,
        filter,
        action_sql,
    })
}

fn json_to_prop(v: JsonValue) -> PropertyValue {
    match v {
        JsonValue::Null => PropertyValue::Null,
        JsonValue::Bool(b) => PropertyValue::Bool(b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                PropertyValue::Int(i)
            } else {
                PropertyValue::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        JsonValue::String(s) => PropertyValue::String(s),
        other => PropertyValue::String(other.to_string()),
    }
}
