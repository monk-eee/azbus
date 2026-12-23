//! `/clock` on the admin server, only with `--test-clock`.
//!
//! The paths and parameters are those of the `azuniverse` host, which forwards changes of its own
//! clock to registered products.

use crate::atompub_xml::format_iso8601_utc;
use crate::faults::json_response;
use crate::http_server::parse_query;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Response, StatusCode, Uri};
use axum::routing::{get, post};
use azuniverse_clock::{ParseError, TestClock, parse_duration, parse_instant};
use serde_json::json;

/// Builds the `/clock` admin routes mounted via `Admin::with_routes`.
pub(crate) fn clock_admin_router(clock: TestClock) -> Router {
    Router::new()
        .route("/clock", get(show))
        .route("/clock/set", post(set))
        .route("/clock/advance", post(advance))
        .route("/clock/freeze", post(freeze))
        .route("/clock/resume", post(resume))
        .with_state(clock)
}

async fn show(State(clock): State<TestClock>) -> Response<Body> {
    let now = clock.now_millis();
    json_response(
        StatusCode::OK,
        &json!({
            "unix_ms": now,
            "time": format_iso8601_utc(now),
            "frozen": clock.is_frozen(),
            "offset_ms": clock.offset_millis(),
        }),
    )
}

async fn set(State(clock): State<TestClock>, uri: Uri) -> Response<Body> {
    match parse_instant(&parameter(&uri, "at")) {
        Ok(at) => {
            clock.set(at);
            show(State(clock)).await
        }
        Err(problem) => refuse("at=2033-11-06T08:49:37Z", problem),
    }
}

async fn advance(State(clock): State<TestClock>, uri: Uri) -> Response<Body> {
    match parse_duration(&parameter(&uri, "by")) {
        Ok(by) => {
            clock.advance(by);
            show(State(clock)).await
        }
        Err(problem) => refuse("by=PT1H", problem),
    }
}

async fn freeze(State(clock): State<TestClock>) -> Response<Body> {
    clock.freeze();
    show(State(clock)).await
}

async fn resume(State(clock): State<TestClock>) -> Response<Body> {
    clock.resume();
    show(State(clock)).await
}

fn refuse(example: &str, problem: ParseError) -> Response<Body> {
    let error = format!("{problem}; use for example ?{example}");
    json_response(StatusCode::BAD_REQUEST, &json!({ "error": error }))
}

fn parameter(uri: &Uri, name: &str) -> String {
    parse_query(uri.query().unwrap_or_default())
        .remove(name)
        .unwrap_or_default()
}
