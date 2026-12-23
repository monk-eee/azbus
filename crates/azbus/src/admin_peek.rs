//! Read-only, non-destructive loopback admin peek endpoint (`GET /admin/peek/{*entity}`).
//!
//! Mounted on the loopback admin server (`port 10042`) via `Admin::with_routes` so the
//! Azuniverse UI Service Bus Explorer can inspect active and dead-letter queue/subscription
//! messages without consuming, locking, or incrementing delivery counts.

use crate::atompub_xml::format_iso8601_utc;
use crate::http_server::{parse_query, split_once_ignore_case};
use crate::store::BrokerStore;
use crate::wire::{
    BrokerMessage, EntityName, SequenceNumber, ServiceBusError, SubQueue, subscription_storage_path,
};
use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{Response, StatusCode, Uri, header};
use axum::routing::get;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use serde_json::json;

const CONTENT_TYPE_JSON: &str = "application/json";
const DEFAULT_PEEK_COUNT: u32 = 32;
const MIN_PEEK_COUNT: u32 = 1;
const MAX_PEEK_COUNT: u32 = 64;
const DEFAULT_FROM_SEQ: i64 = 1;
const MAX_PEEK_BODY_BYTES: usize = 64 * 1024;

/// Builds the read-only `/admin/peek/{*entity}` admin router mounted via `Admin::with_routes`.
pub fn admin_peek_router(store: BrokerStore) -> Router {
    Router::new()
        .route("/admin/peek/{*entity}", get(handle_admin_peek))
        .with_state(store)
}

#[derive(Serialize)]
struct PeekResponse<'a> {
    entity: &'a str,
    subqueue: &'static str,
    messages: Vec<PeekedMessage>,
}

#[derive(Serialize)]
struct PeekedMessage {
    sequence_number: i64,
    message_id: Option<String>,
    enqueued_time_utc: String,
    delivery_count: u32,
    correlation_id: Option<String>,
    subject: Option<String>,
    session_id: Option<String>,
    content_type: Option<String>,
    dead_letter_reason: Option<String>,
    dead_letter_error_description: Option<String>,
    body_utf8: Option<String>,
    body_base64: String,
    body_bytes: usize,
    body_truncated: bool,
}

async fn handle_admin_peek(
    State(store): State<BrokerStore>,
    Path(raw_entity): Path<String>,
    uri: Uri,
) -> Response<Body> {
    let storage_entity = match resolve_peek_entity(&raw_entity) {
        Ok(entity) => entity,
        Err(err) => {
            return json_error(StatusCode::BAD_REQUEST, &err.to_string());
        }
    };

    let query = parse_query(uri.query().unwrap_or(""));

    let (sub_queue, subqueue_label) =
        match parse_subqueue(query.get("subqueue").map(String::as_str)) {
            Ok(pair) => pair,
            Err(msg) => return json_error(StatusCode::BAD_REQUEST, &msg),
        };

    let count = match query.get("count") {
        Some(raw) => match raw.parse::<u32>() {
            Ok(n) => n.clamp(MIN_PEEK_COUNT, MAX_PEEK_COUNT),
            Err(_) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    &format!("invalid `count` query parameter `{raw}`; expected unsigned integer"),
                );
            }
        },
        None => DEFAULT_PEEK_COUNT,
    };

    let from_seq = match query.get("from_seq") {
        Some(raw) => match raw.parse::<i64>() {
            Ok(seq) => seq.max(1),
            Err(_) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    &format!("invalid `from_seq` query parameter `{raw}`; expected 64-bit integer"),
                );
            }
        },
        None => DEFAULT_FROM_SEQ,
    };

    let max_count = usize::try_from(count).unwrap_or(usize::try_from(MAX_PEEK_COUNT).unwrap_or(64));

    match store
        .peek_previews(
            storage_entity.clone(),
            sub_queue,
            SequenceNumber(from_seq),
            max_count,
            MAX_PEEK_BODY_BYTES,
        )
        .await
    {
        Ok(messages) => {
            let payload = PeekResponse {
                entity: storage_entity.as_str(),
                subqueue: subqueue_label,
                messages: messages.into_iter().map(format_peeked_message).collect(),
            };
            json_serialize_response(StatusCode::OK, &payload)
        }
        Err(ServiceBusError::EntityNotFound(name)) => json_error(
            StatusCode::NOT_FOUND,
            &format!("messaging entity `{name}` could not be found"),
        ),
        Err(
            err @ (ServiceBusError::InvalidEntityName(_) | ServiceBusError::InvalidArgument(_)),
        ) => json_error(StatusCode::BAD_REQUEST, &err.to_string()),
        Err(err) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

fn resolve_peek_entity(raw: &str) -> Result<EntityName, ServiceBusError> {
    let trimmed = raw.trim();
    if let Some((topic_raw, sub_raw)) = split_once_ignore_case(trimmed, "/subscriptions/") {
        let topic = EntityName::parse(topic_raw)?;
        let sub = EntityName::parse(sub_raw)?;
        return Ok(subscription_storage_path(&topic, &sub));
    }
    EntityName::parse(trimmed)
}

fn parse_subqueue(raw: Option<&str>) -> Result<(SubQueue, &'static str), String> {
    match raw.map(str::to_ascii_lowercase).as_deref() {
        None | Some("active") => Ok((SubQueue::Main, "active")),
        Some("deadletter" | "dlq") => Ok((SubQueue::DeadLetter, "deadletter")),
        Some("transfer_dlq") => Ok((SubQueue::TransferDeadLetter, "transfer_dlq")),
        Some(other) => Err(format!(
            "invalid `subqueue` query parameter `{other}`; expected active, deadletter, dlq, or transfer_dlq"
        )),
    }
}

fn format_peeked_message((msg, body_bytes): (BrokerMessage, usize)) -> PeekedMessage {
    let body_truncated = body_bytes > MAX_PEEK_BODY_BYTES;
    let body_slice = if body_truncated {
        &msg.body[..MAX_PEEK_BODY_BYTES]
    } else {
        &msg.body
    };
    let body_base64 = STANDARD.encode(body_slice);
    let body_utf8 = match std::str::from_utf8(body_slice) {
        Ok(text) => Some(text.to_owned()),
        // The cut may be in the middle of a character.
        Err(error) if body_truncated && error.error_len().is_none() => {
            let whole = &body_slice[..error.valid_up_to()];
            Some(String::from_utf8_lossy(whole).into_owned())
        }
        Err(_) => None,
    };

    PeekedMessage {
        sequence_number: msg.sequence_number.0,
        message_id: msg.message_id,
        enqueued_time_utc: format_iso8601_utc(msg.enqueued_at_ms),
        delivery_count: msg.delivery_count,
        correlation_id: msg.correlation_id,
        subject: msg.subject,
        session_id: msg.session_id,
        content_type: msg.content_type,
        dead_letter_reason: msg.dead_letter_reason,
        dead_letter_error_description: msg.dead_letter_description,
        body_utf8,
        body_base64,
        body_bytes,
        body_truncated,
    }
}

fn json_error(status: StatusCode, error: &str) -> Response<Body> {
    let body = json!({ "error": error }).to_string();
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, CONTENT_TYPE_JSON)
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn json_serialize_response<T: Serialize>(status: StatusCode, payload: &T) -> Response<Body> {
    match serde_json::to_string(payload) {
        Ok(body) => Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, CONTENT_TYPE_JSON)
            .body(Body::from(body))
            .unwrap_or_else(|_| Response::new(Body::empty())),
        Err(err) => json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("failed to serialize peek response: {err}"),
        ),
    }
}
