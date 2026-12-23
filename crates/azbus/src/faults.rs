//! Opt-in deterministic fault injection built directly on `azuniverse-faults` (`=0.2.1`).
//!
//! Mounted on the loopback admin server (`port 10042`) only when `--fault-injection` is enabled.

use crate::atompub_xml::render_error_xml;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderValue, Response, StatusCode, header};
use axum::routing::{delete, get};
use azuniverse_faults::{FaultSpec, Faults, Outcome, RuleSpec};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const MAX_RULE_BODY_BYTES: usize = 32 * 1024;
const CONTENT_TYPE_JSON: &str = "application/json";
const CONTENT_TYPE_XML: &str = "application/xml;charset=utf-8";

/// Builds the `/faults` and `/faults/{id}` admin routes mounted via `Admin::with_routes`.
pub fn faults_admin_router(faults: Arc<Faults>) -> Router {
    Router::new()
        .route(
            "/faults",
            get(list_faults).post(add_fault).delete(clear_faults),
        )
        .route("/faults/{id}", delete(remove_fault))
        .with_state(faults)
}

async fn list_faults(State(faults): State<Arc<Faults>>) -> Response<Body> {
    match faults.snapshot() {
        Ok(snap) => json_response(StatusCode::OK, &json!({ "rules": snap.rules })),
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": err.to_string() }),
        ),
    }
}

async fn add_fault(State(faults): State<Arc<Faults>>, body: Body) -> Response<Body> {
    let Ok(bytes) = to_bytes(body, MAX_RULE_BODY_BYTES).await else {
        return json_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &json!({ "error": "fault rule body exceeds 32 KiB limit" }),
        );
    };
    let rule: RuleSpec = match serde_json::from_slice(&bytes) {
        Ok(r) => r,
        Err(err) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": format!("invalid fault rule JSON: {err}") }),
            );
        }
    };
    match faults.add(rule) {
        Ok(id) => json_response(StatusCode::CREATED, &json!({ "id": id })),
        Err(err) => json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": err.to_string() }),
        ),
    }
}

async fn remove_fault(State(faults): State<Arc<Faults>>, Path(id): Path<u64>) -> Response<Body> {
    match faults.remove(id) {
        Ok(true) => json_response(StatusCode::OK, &json!({ "deleted": id })),
        Ok(false) => json_response(
            StatusCode::NOT_FOUND,
            &json!({ "error": "fault rule not found" }),
        ),
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": err.to_string() }),
        ),
    }
}

async fn clear_faults(State(faults): State<Arc<Faults>>) -> Response<Body> {
    match faults.clear() {
        Ok(()) => json_response(StatusCode::OK, &json!({ "cleared": true })),
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &json!({ "error": err.to_string() }),
        ),
    }
}

/// Evaluates HTTP/AtomPub fault rules, applying any configured delay and returning an error
/// response if a rule fired.
pub async fn maybe_inject_http_fault(
    faults: &Faults,
    method: &str,
    path: &str,
) -> Option<Response<Body>> {
    let matched = faults.take_match("servicebus", method, path).ok()??;
    if matched.action.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(matched.action.delay_ms)).await;
    }
    match matched.action.outcome {
        Outcome::Continue => None,
        Outcome::Respond(spec) => Some(fault_http_response(&spec)),
        Outcome::ResetConnection => Some(fault_http_response(&FaultSpec {
            status: 503,
            error_code: "ConnectionReset".to_owned(),
            message: "injected connection reset fault".to_owned(),
            retry_after_secs: None,
        })),
    }
}

/// Outcome of evaluating an AMQP fault rule on a Service Bus operation.
pub enum AmqpFaultOutcome {
    Continue,
    Reject {
        condition: &'static str,
        description: String,
    },
    ResetConnection,
}

/// Evaluates AMQP fault rules (`service = "servicebus"`, `method = "SEND"`, `path = "/<entity>"`).
pub async fn maybe_inject_amqp_fault(
    faults: &Faults,
    method: &str,
    entity_path: &str,
) -> AmqpFaultOutcome {
    let path = if entity_path.starts_with('/') {
        entity_path.to_owned()
    } else {
        format!("/{entity_path}")
    };
    let Ok(Some(matched)) = faults.take_match("servicebus", method, &path) else {
        return AmqpFaultOutcome::Continue;
    };
    if matched.action.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(matched.action.delay_ms)).await;
    }
    match matched.action.outcome {
        Outcome::Continue => AmqpFaultOutcome::Continue,
        Outcome::ResetConnection => AmqpFaultOutcome::ResetConnection,
        Outcome::Respond(spec) => {
            let condition = match spec.status {
                429 => "com.microsoft:server-busy",
                503 => "amqp:resource-limit-exceeded",
                401 | 403 => "amqp:unauthorized-access",
                404 => "amqp:not-found",
                _ => "amqp:internal-error",
            };
            let description = if spec.message.is_empty() {
                spec.error_code
            } else {
                format!("{}: {}", spec.error_code, spec.message)
            };
            AmqpFaultOutcome::Reject {
                condition,
                description,
            }
        }
    }
}

fn fault_http_response(spec: &FaultSpec) -> Response<Body> {
    let status = StatusCode::from_u16(spec.status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
    let detail = if spec.message.is_empty() {
        spec.error_code.clone()
    } else {
        format!("{}: {}", spec.error_code, spec.message)
    };
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, CONTENT_TYPE_XML);
    if let Some(retry_after) = spec.retry_after_secs
        && let Ok(hv) = HeaderValue::from_str(&retry_after.to_string())
    {
        builder = builder.header(header::RETRY_AFTER, hv);
    }
    builder
        .body(Body::from(render_error_xml(status.as_u16(), &detail)))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

pub(crate) fn json_response(status: StatusCode, payload: &serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, CONTENT_TYPE_JSON)
        .body(Body::from(payload.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}
