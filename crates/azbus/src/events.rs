//! Opt-in Service Bus Event Grid delivery via `azuniverse-events` (`=0.2.1`).

use crate::atompub_xml::format_iso8601_utc;
use crate::wire::EntityName;
use azuniverse_clock::Clock;
use azuniverse_events::{
    DeadLetterStore, Event, EventGridEvent, EventPublisher as _, HttpPublisher, PublishOptions,
};
use azuniverse_runtime::exec;
use ohno::{AppError, IntoAppError as _};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tempfile::TempDir;
use tracing::warn;

const EVENT_ACTIVE_NO_LISTENERS: &str =
    "Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners";
const EVENT_DLQ_NO_LISTENERS: &str =
    "Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners";

/// Asynchronous Event Grid emitter for Service Bus broker notifications.
#[derive(Clone)]
pub struct EventEmitter {
    publisher: Arc<HttpPublisher>,
    clock: Arc<dyn Clock>,
    namespace_name: String,
    next_id: Arc<AtomicU64>,
    _temp_dir: Option<Arc<TempDir>>,
}

impl EventEmitter {
    /// Builds an opt-in [`EventEmitter`] targeting `endpoint` (loopback HTTP or HTTPS).
    ///
    /// Must be called off async executor threads when creating the dead-letter directory.
    ///
    /// # Errors
    ///
    /// Returns [`AppError`] if `endpoint` is invalid or dead-letter storage cannot be initialized.
    pub fn open(
        endpoint: &str,
        data_dir: Option<&Path>,
        namespace_name: impl Into<String>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, AppError> {
        let (dlq_dir, temp_dir) = match data_dir {
            Some(dir) => {
                let sub = dir.join("event-dead-letters");
                std::fs::create_dir_all(&sub)
                    .into_app_err("failed to create event dead-letter directory")?;
                let canonical = std::fs::canonicalize(&sub)
                    .into_app_err("failed to canonicalize event dead-letter directory")?;
                (canonical, None)
            }
            None => {
                let tmp = TempDir::new()
                    .into_app_err("failed to create ephemeral event dead-letter directory")?;
                let canonical = std::fs::canonicalize(tmp.path())
                    .into_app_err("failed to canonicalize ephemeral event dead-letter directory")?;
                (canonical, Some(Arc::new(tmp)))
            }
        };

        let dead_letters = DeadLetterStore::open(&dlq_dir, 1_000)
            .into_app_err("failed to open azuniverse-events dead-letter store")?;
        let timers = azuniverse_clock::tick::Clock::new_tokio();
        let publisher = HttpPublisher::new(
            endpoint,
            timers,
            Arc::clone(&clock),
            PublishOptions::default(),
            dead_letters,
        )
        .into_app_err("failed to initialize azuniverse-events HTTP publisher")?;

        Ok(Self {
            publisher: Arc::new(publisher),
            clock,
            namespace_name: namespace_name.into(),
            next_id: Arc::new(AtomicU64::new(1)),
            _temp_dir: temp_dir,
        })
    }

    /// Fires `Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners` asynchronously on `arty`.
    pub fn emit_active_available(&self, entity: &EntityName) {
        self.emit(EVENT_ACTIVE_NO_LISTENERS, entity);
    }

    /// Fires `Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners` asynchronously on `arty`.
    pub fn emit_dead_letter_available(&self, entity: &EntityName) {
        self.emit(EVENT_DLQ_NO_LISTENERS, entity);
    }

    fn emit(&self, event_type: &str, entity: &EntityName) {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed);
        let now_ms = self.clock.now_millis();
        let entity_path = entity.as_str();
        let (entity_type, queue_name, topic_name, subscription_name) =
            if let Some((topic, sub)) = entity_path.split_once("/subscriptions/") {
                ("subscriber", "", topic, sub)
            } else {
                ("queue", entity_path, "", "")
            };
        let event = Event::EventGrid(EventGridEvent {
            id: format!("azbus-evt-{seq}"),
            event_type: event_type.to_owned(),
            subject: entity_path.to_owned(),
            event_time: format_iso8601_utc(now_ms),
            data_version: "1.0".to_owned(),
            metadata_version: "1".to_owned(),
            data: json!({
                "namespaceName": self.namespace_name,
                "requestUri": format!("sb://{}/{entity_path}", self.namespace_name),
                "entityType": entity_type,
                "queueName": queue_name,
                "topicName": topic_name,
                "subscriptionName": subscription_name,
            }),
        });
        let publisher = Arc::clone(&self.publisher);
        let evt_name = event_type.to_owned();
        drop(exec::spawn_balanced(async move {
            if let Err(err) = publisher.publish(&event).await {
                warn!(event_type = %evt_name, error = %err, "Event Grid delivery failed");
            }
        }));
    }
}
