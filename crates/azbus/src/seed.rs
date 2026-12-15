//! Declarative idempotent `azbus.toml` seeding built on `azuniverse-seed`.

use crate::store::BrokerStore;
use crate::wire::{
    DEFAULT_LOCK_DURATION_MS, DEFAULT_MAX_DELIVERY_COUNT, DEFAULT_MESSAGE_TTL_MS, EntityName,
    QueueConfig,
};
use azuniverse_clock::parse_duration;
use azuniverse_seed::{DEFAULT_MAX_SEED_FILE_BYTES, load_seed_file, parse_seed_str};
use ohno::{AppError, IntoAppError as _};
use serde::Deserialize;
use std::path::Path;

/// Top-level `azbus.toml` seed document.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedDocument {
    #[serde(default)]
    pub namespace: Option<NamespaceSeed>,
    #[serde(default)]
    pub queues: Vec<QueueSeed>,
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
        Ok(QueueConfig {
            name,
            lock_duration_ms,
            max_delivery_count: self
                .max_delivery_count
                .unwrap_or(DEFAULT_MAX_DELIVERY_COUNT),
            default_ttl_ms,
            dead_letter_on_expiration: self.dead_lettering_on_message_expiration,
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
    Ok(configs.len())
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
