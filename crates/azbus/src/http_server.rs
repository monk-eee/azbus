//! HTTP/1.1 + HTTP/2 AtomPub Administration REST and HTTP Data Plane REST router on `arty`.

use crate::amqp_conn::BrokerState;
use crate::atompub_xml::{
    format_iso8601_utc, parse_queue_description, parse_rule_description,
    parse_subscription_description, parse_topic_description, render_error_xml,
    render_namespace_info, render_queue_entry, render_queue_feed, render_rule_entry,
    render_rule_feed, render_subscription_entry, render_subscription_feed, render_topic_entry,
    render_topic_feed,
};
use crate::auth::{AuthContext, AuthFailure, Operation};
use crate::http_guard::{Guard, HttpAccess, guard};
use crate::store::BrokerStore;
use crate::wire::{
    BrokerMessage, EntityName, LockToken, NewMessage, PropertyValue, ReceiveMode, SequenceNumber,
    ServiceBusError, SubQueue, subscription_storage_path,
};
use crate::ws_amqp::ws_amqp_handler;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{
    HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, header,
};
use axum::middleware::from_fn_with_state;
use axum::routing::get;
use ring::rand::{SecureRandom as _, SystemRandom};
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Upper bound on inbound HTTP request bodies (4 MiB).
const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
const CONTENT_TYPE_ENTRY: &str = "application/atom+xml;type=entry;charset=utf-8";
const CONTENT_TYPE_FEED: &str = "application/atom+xml;type=feed;charset=utf-8";
const CONTENT_TYPE_XML: &str = "application/xml;charset=utf-8";

/// Shared HTTP server state for AtomPub, HTTP Data Plane, and AMQP-over-WebSockets routes.
#[derive(Clone)]
pub struct HttpState {
    pub store: BrokerStore,
    pub broker: BrokerState,
    pub auth: Option<AuthContext>,
    pub faults: Option<std::sync::Arc<azuniverse_faults::Faults>>,
    pub namespace_name: String,
    pub is_tls: bool,
    pub access: HttpAccess,
}

/// Builds the Axum router served by `azuniverse_runtime::serve_arty` on port `10041`.
pub fn build_http_router(state: HttpState) -> Router {
    let issuer_router = state
        .auth
        .as_ref()
        .and_then(AuthContext::local_issuer)
        .map(azuniverse_identity::LocalIssuer::router);
    let access = std::sync::Arc::new(Guard::new(&state.access));
    let router = Router::new()
        .route("/$servicebus/websocket", get(ws_amqp_handler))
        // The .NET SDK adds a trailing slash.
        .route("/$servicebus/websocket/", get(ws_amqp_handler))
        .fallback(handle_http_request)
        .with_state(state);
    let router = match issuer_router {
        Some(issuer) => issuer.merge(router),
        None => router,
    };
    router.layer(from_fn_with_state(access, guard))
}

async fn handle_http_request(State(state): State<HttpState>, req: Request<Body>) -> Response<Body> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();
    let path = percent_decode(uri.path().trim_matches('/'));
    let query = parse_query(uri.query().unwrap_or(""));
    let base_url = resolve_base_url(&headers, state.is_tls);

    if let Some(faults) = &state.faults
        && let Some(fault_resp) =
            crate::faults::maybe_inject_http_fault(faults, method.as_str(), uri.path()).await
    {
        return fault_resp;
    }

    if let Some(auth) = &state.auth
        && auth.is_enforced()
    {
        let required_op = required_http_operation(&method, &path);
        let auth_hdr = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        if let Err(err) = auth.authorize_http(auth_hdr, required_op).await {
            return auth_error_response(err, &base_url);
        }
    }

    let body = match to_bytes(req.into_body(), MAX_HTTP_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return xml_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request payload exceeds 4 MiB limit",
            );
        }
    };

    // 1. Namespace info.
    if path.eq_ignore_ascii_case("$namespaceinfo") {
        if method != Method::GET {
            return xml_error(StatusCode::METHOD_NOT_ALLOWED, "expected GET");
        }
        let now_ms = state.store.now_millis();
        return xml_ok(
            StatusCode::OK,
            CONTENT_TYPE_ENTRY,
            render_namespace_info(&base_url, &state.namespace_name, now_ms),
        );
    }

    // 2. Top-level AtomPub resource feeds.
    if path.eq_ignore_ascii_case("$resources/queues") {
        if method != Method::GET {
            return xml_error(StatusCode::METHOD_NOT_ALLOWED, "expected GET");
        }
        return handle_list_queues(&state, &base_url, &query).await;
    }
    if path.eq_ignore_ascii_case("$resources/topics") {
        if method != Method::GET {
            return xml_error(StatusCode::METHOD_NOT_ALLOWED, "expected GET");
        }
        return handle_list_topics(&state, &base_url, &query).await;
    }

    // 3. HTTP Data Plane REST (`/<entity>/messages[...]`).
    if let Some(resp) =
        try_handle_data_plane(&state, &method, &path, &headers, &body, &base_url).await
    {
        return resp;
    }

    // 4. Subscription/Rule collection feeds & CRUD.
    if let Some((topic_raw, rest)) = split_once_ignore_case(&path, "/subscriptions") {
        let Ok(topic) = EntityName::parse(topic_raw) else {
            return xml_error(StatusCode::BAD_REQUEST, "invalid topic name");
        };
        if rest.is_empty() || rest == "/" {
            if method != Method::GET {
                return xml_error(StatusCode::METHOD_NOT_ALLOWED, "expected GET");
            }
            return handle_list_subscriptions(&state, &base_url, topic, &query).await;
        }
        let Some(sub_and_more) = rest.strip_prefix('/') else {
            return xml_error(StatusCode::NOT_FOUND, "unrecognized subscription path");
        };
        if let Some((sub_raw, rules_rest)) = split_once_ignore_case(sub_and_more, "/rules") {
            let Ok(sub) = EntityName::parse(sub_raw) else {
                return xml_error(StatusCode::BAD_REQUEST, "invalid subscription name");
            };
            if rules_rest.is_empty() || rules_rest == "/" {
                if method != Method::GET {
                    return xml_error(StatusCode::METHOD_NOT_ALLOWED, "expected GET");
                }
                return handle_list_rules(&state, &base_url, topic, sub, &query).await;
            }
            let Some(rule_name) = rules_rest.strip_prefix('/') else {
                return xml_error(StatusCode::NOT_FOUND, "unrecognized rule path");
            };
            return handle_rule_crud(
                &state, &method, &headers, &base_url, topic, sub, rule_name, &body,
            )
            .await;
        }
        let Ok(sub) = EntityName::parse(sub_and_more) else {
            return xml_error(StatusCode::BAD_REQUEST, "invalid subscription name");
        };
        return handle_subscription_crud(&state, &method, &headers, &base_url, topic, sub, &body)
            .await;
    }

    // 5. Queue / Topic AtomPub CRUD (`/<entity>`).
    if path.is_empty() {
        return xml_error(StatusCode::NOT_FOUND, "missing entity path");
    }
    let Ok(entity) = EntityName::parse(&path) else {
        return xml_error(
            StatusCode::BAD_REQUEST,
            &format!("invalid entity name `{path}`"),
        );
    };
    handle_queue_or_topic_crud(&state, &method, &headers, &base_url, entity, &body).await
}

async fn handle_list_queues(
    state: &HttpState,
    base_url: &str,
    query: &BTreeMap<String, String>,
) -> Response<Body> {
    let (skip, top) = parse_paging(query);
    match state.store.list_queue_records(skip, top).await {
        Ok(records) => {
            let now_ms = state.store.now_millis();
            xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_FEED,
                render_queue_feed(base_url, &records, now_ms),
            )
        }
        Err(err) => sb_error(err),
    }
}

async fn handle_list_topics(
    state: &HttpState,
    base_url: &str,
    query: &BTreeMap<String, String>,
) -> Response<Body> {
    let (skip, top) = parse_paging(query);
    match state.store.list_topic_records(skip, top).await {
        Ok(records) => {
            let now_ms = state.store.now_millis();
            xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_FEED,
                render_topic_feed(base_url, &records, now_ms),
            )
        }
        Err(err) => sb_error(err),
    }
}

async fn handle_list_subscriptions(
    state: &HttpState,
    base_url: &str,
    topic: EntityName,
    query: &BTreeMap<String, String>,
) -> Response<Body> {
    let (skip, top) = parse_paging(query);
    match state
        .store
        .list_subscription_records(topic.clone(), skip, top)
        .await
    {
        Ok(records) => {
            let now_ms = state.store.now_millis();
            xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_FEED,
                render_subscription_feed(base_url, topic.as_str(), &records, now_ms),
            )
        }
        Err(err) => sb_error(err),
    }
}

async fn handle_list_rules(
    state: &HttpState,
    base_url: &str,
    topic: EntityName,
    sub: EntityName,
    query: &BTreeMap<String, String>,
) -> Response<Body> {
    let (skip, top) = parse_paging(query);
    match state
        .store
        .list_rule_records(topic.clone(), sub.clone(), skip, top)
        .await
    {
        Ok(records) => {
            let now_ms = state.store.now_millis();
            xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_FEED,
                render_rule_feed(base_url, topic.as_str(), sub.as_str(), &records, now_ms),
            )
        }
        Err(err) => sb_error(err),
    }
}

async fn handle_queue_or_topic_crud(
    state: &HttpState,
    method: &Method,
    headers: &HeaderMap,
    base_url: &str,
    name: EntityName,
    body: &[u8],
) -> Response<Body> {
    let now_ms = state.store.now_millis();
    match *method {
        Method::GET => {
            match state.store.get_queue(name.clone()).await {
                Ok(Some(rec)) => {
                    return xml_ok(
                        StatusCode::OK,
                        CONTENT_TYPE_ENTRY,
                        with_xml_decl(&render_queue_entry(base_url, &rec, now_ms)),
                    );
                }
                Ok(None) => {}
                Err(err) => return sb_error(err),
            }
            match state.store.get_topic(name.clone()).await {
                Ok(Some(rec)) => xml_ok(
                    StatusCode::OK,
                    CONTENT_TYPE_ENTRY,
                    with_xml_decl(&render_topic_entry(base_url, &rec, now_ms)),
                ),
                Ok(None) => xml_error(
                    StatusCode::NOT_FOUND,
                    &format!("messaging entity `{name}` could not be found"),
                ),
                Err(err) => sb_error(err),
            }
        }
        Method::PUT => {
            let Ok(xml) = std::str::from_utf8(body) else {
                return xml_error(StatusCode::BAD_REQUEST, "AtomPub XML body must be UTF-8");
            };
            let is_update = headers.contains_key(header::IF_MATCH);
            if xml.contains("TopicDescription") {
                let cfg = match parse_topic_description(name, xml) {
                    Ok(c) => c,
                    Err(err) => return sb_error(err),
                };
                let res = if is_update {
                    state.store.update_topic(cfg).await
                } else {
                    state.store.create_topic(cfg).await
                };
                match res {
                    Ok(rec) => xml_ok(
                        if is_update {
                            StatusCode::OK
                        } else {
                            StatusCode::CREATED
                        },
                        CONTENT_TYPE_ENTRY,
                        with_xml_decl(&render_topic_entry(base_url, &rec, now_ms)),
                    ),
                    Err(err) => sb_error(err),
                }
            } else {
                let cfg = match parse_queue_description(name, xml) {
                    Ok(c) => c,
                    Err(err) => return sb_error(err),
                };
                let res = if is_update {
                    state.store.update_queue(cfg).await
                } else {
                    state.store.create_queue(cfg).await
                };
                match res {
                    Ok(rec) => xml_ok(
                        if is_update {
                            StatusCode::OK
                        } else {
                            StatusCode::CREATED
                        },
                        CONTENT_TYPE_ENTRY,
                        with_xml_decl(&render_queue_entry(base_url, &rec, now_ms)),
                    ),
                    Err(err) => sb_error(err),
                }
            }
        }
        Method::DELETE => {
            match state.store.delete_queue(name.clone()).await {
                Ok(true) => return empty_response(StatusCode::OK),
                Ok(false) => {}
                Err(err) => return sb_error(err),
            }
            match state.store.delete_topic(name.clone()).await {
                Ok(true) => empty_response(StatusCode::OK),
                Ok(false) => xml_error(
                    StatusCode::NOT_FOUND,
                    &format!("messaging entity `{name}` could not be found"),
                ),
                Err(err) => sb_error(err),
            }
        }
        _ => xml_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

async fn handle_subscription_crud(
    state: &HttpState,
    method: &Method,
    headers: &HeaderMap,
    base_url: &str,
    topic: EntityName,
    sub: EntityName,
    body: &[u8],
) -> Response<Body> {
    let now_ms = state.store.now_millis();
    match *method {
        Method::GET => match state
            .store
            .get_subscription(topic.clone(), sub.clone())
            .await
        {
            Ok(Some(rec)) => xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_ENTRY,
                with_xml_decl(&render_subscription_entry(base_url, &rec, now_ms)),
            ),
            Ok(None) => xml_error(
                StatusCode::NOT_FOUND,
                &format!("subscription `{topic}/subscriptions/{sub}` could not be found"),
            ),
            Err(err) => sb_error(err),
        },
        Method::PUT => {
            let Ok(xml) = std::str::from_utf8(body) else {
                return xml_error(StatusCode::BAD_REQUEST, "AtomPub XML body must be UTF-8");
            };
            let (cfg, default_rule) = match parse_subscription_description(topic, sub, xml) {
                Ok(v) => v,
                Err(err) => return sb_error(err),
            };
            let is_update = headers.contains_key(header::IF_MATCH);
            let res = if is_update {
                state.store.update_subscription(cfg).await
            } else {
                state.store.create_subscription(cfg, default_rule).await
            };
            match res {
                Ok(rec) => xml_ok(
                    if is_update {
                        StatusCode::OK
                    } else {
                        StatusCode::CREATED
                    },
                    CONTENT_TYPE_ENTRY,
                    with_xml_decl(&render_subscription_entry(base_url, &rec, now_ms)),
                ),
                Err(err) => sb_error(err),
            }
        }
        Method::DELETE => match state
            .store
            .delete_subscription(topic.clone(), sub.clone())
            .await
        {
            Ok(true) => empty_response(StatusCode::OK),
            Ok(false) => xml_error(
                StatusCode::NOT_FOUND,
                &format!("subscription `{topic}/subscriptions/{sub}` could not be found"),
            ),
            Err(err) => sb_error(err),
        },
        _ => xml_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_rule_crud(
    state: &HttpState,
    method: &Method,
    headers: &HeaderMap,
    base_url: &str,
    topic: EntityName,
    sub: EntityName,
    rule_name: &str,
    body: &[u8],
) -> Response<Body> {
    if rule_name.is_empty() || rule_name.contains('/') {
        return xml_error(StatusCode::BAD_REQUEST, "invalid rule name");
    }
    let now_ms = state.store.now_millis();
    match *method {
        Method::GET => match state
            .store
            .get_rule(topic.clone(), sub.clone(), rule_name.to_owned())
            .await
        {
            Ok(Some(rec)) => xml_ok(
                StatusCode::OK,
                CONTENT_TYPE_ENTRY,
                with_xml_decl(&render_rule_entry(
                    base_url,
                    topic.as_str(),
                    sub.as_str(),
                    &rec,
                    now_ms,
                )),
            ),
            Ok(None) => xml_error(
                StatusCode::NOT_FOUND,
                &format!("rule `{rule_name}` could not be found"),
            ),
            Err(err) => sb_error(err),
        },
        Method::PUT => {
            let Ok(xml) = std::str::from_utf8(body) else {
                return xml_error(StatusCode::BAD_REQUEST, "AtomPub XML body must be UTF-8");
            };
            let rule = match parse_rule_description(rule_name, xml) {
                Ok(r) => r,
                Err(err) => return sb_error(err),
            };
            let is_update = headers.contains_key(header::IF_MATCH);
            if is_update {
                if let Err(err) = state
                    .store
                    .upsert_rule(topic.clone(), sub.clone(), rule)
                    .await
                {
                    return sb_error(err);
                }
                match state
                    .store
                    .get_rule(topic.clone(), sub.clone(), rule_name.to_owned())
                    .await
                {
                    Ok(Some(rec)) => xml_ok(
                        StatusCode::OK,
                        CONTENT_TYPE_ENTRY,
                        with_xml_decl(&render_rule_entry(
                            base_url,
                            topic.as_str(),
                            sub.as_str(),
                            &rec,
                            now_ms,
                        )),
                    ),
                    Ok(None) => xml_error(StatusCode::NOT_FOUND, "rule not found after update"),
                    Err(err) => sb_error(err),
                }
            } else {
                match state
                    .store
                    .create_rule(topic.clone(), sub.clone(), rule)
                    .await
                {
                    Ok(rec) => xml_ok(
                        StatusCode::CREATED,
                        CONTENT_TYPE_ENTRY,
                        with_xml_decl(&render_rule_entry(
                            base_url,
                            topic.as_str(),
                            sub.as_str(),
                            &rec,
                            now_ms,
                        )),
                    ),
                    Err(err) => sb_error(err),
                }
            }
        }
        Method::DELETE => match state
            .store
            .remove_rule(topic, sub, rule_name.to_owned())
            .await
        {
            Ok(()) => empty_response(StatusCode::OK),
            Err(err) => sb_error(err),
        },
        _ => xml_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
    }
}

/// Handles HTTP Data Plane REST operations (`/<entity>/messages`, `/messages/head`, `/messages/<seq>/<lock>`).
async fn try_handle_data_plane(
    state: &HttpState,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    base_url: &str,
) -> Option<Response<Body>> {
    // Match `/<entity>/messages` (send) or `/<entity>/messages/...` (head / lock ops).
    let (entity_raw, suffix) = if let Some(prefix) = strip_suffix_ignore_case(path, "/messages") {
        (prefix, "")
    } else if let Some((prefix, rest)) = split_once_ignore_case(path, "/messages/") {
        (prefix, rest)
    } else {
        return None;
    };

    let (storage_entity, sub_queue, canonical_url_path) = match parse_http_entity(entity_raw) {
        Ok(v) => v,
        Err(err) => return Some(sb_error(err)),
    };

    // POST /<entity>/messages -> send to queue or publish to topic.
    if suffix.is_empty() {
        if *method != Method::POST {
            return Some(xml_error(
                StatusCode::METHOD_NOT_ALLOWED,
                "expected POST for /messages",
            ));
        }
        if sub_queue != SubQueue::Main {
            return Some(xml_error(
                StatusCode::BAD_REQUEST,
                "cannot send directly to a dead-letter sub-queue",
            ));
        }
        let msg = match build_new_message_from_http(headers, body) {
            Ok(m) => m,
            Err(err) => return Some(sb_error(err)),
        };
        let is_topic = match state.store.topic_exists(storage_entity.clone()).await {
            Ok(v) => v,
            Err(err) => return Some(sb_error(err)),
        };
        let res = if is_topic {
            state
                .store
                .publish_to_topic(storage_entity.clone(), vec![msg])
                .await
                .map(|_| ())
        } else {
            state
                .store
                .enqueue(storage_entity.clone(), vec![msg])
                .await
                .map(|_| ())
        };
        return Some(match res {
            Ok(()) => {
                state.broker.notify_enqueued(&storage_entity);
                empty_response(StatusCode::CREATED)
            }
            Err(err) => sb_error(err),
        });
    }

    // POST|DELETE /<entity>/messages/head -> peek-lock or receive-and-delete.
    if suffix.eq_ignore_ascii_case("head") {
        let mode = match *method {
            Method::POST => ReceiveMode::PeekLock,
            Method::DELETE => ReceiveMode::ReceiveAndDelete,
            _ => {
                return Some(xml_error(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "expected POST or DELETE for /messages/head",
                ));
            }
        };
        let msgs = match state
            .store
            .receive(storage_entity, sub_queue, mode, 1)
            .await
        {
            Ok(m) => m,
            Err(err) => return Some(sb_error(err)),
        };
        let Some(msg) = msgs.into_iter().next() else {
            return Some(empty_response(StatusCode::NO_CONTENT));
        };
        let status = if mode == ReceiveMode::PeekLock {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        };
        return Some(build_http_message_response(
            status,
            &msg,
            base_url,
            &canonical_url_path,
        ));
    }

    // DELETE|PUT|POST /<entity>/messages/<seq>/<lock_token>
    if let Some((seq_raw, token_raw)) = suffix.split_once('/') {
        let Ok(_seq) = seq_raw.parse::<i64>() else {
            return Some(xml_error(
                StatusCode::BAD_REQUEST,
                "invalid sequence number",
            ));
        };
        let Some(token) = LockToken::from_uuid_string(token_raw) else {
            return Some(xml_error(
                StatusCode::BAD_REQUEST,
                "invalid lock token UUID",
            ));
        };
        return Some(match *method {
            Method::DELETE => match state.store.complete(storage_entity, sub_queue, token).await {
                Ok(()) => empty_response(StatusCode::OK),
                Err(err) => sb_error(err),
            },
            Method::PUT => match state.store.abandon(storage_entity, sub_queue, token).await {
                Ok(()) => empty_response(StatusCode::OK),
                Err(err) => sb_error(err),
            },
            Method::POST => match state
                .store
                .renew_lock(storage_entity, sub_queue, token)
                .await
            {
                Ok(exp_ms) => {
                    let mut resp = empty_response(StatusCode::OK);
                    let mut props = Map::new();
                    props.insert(
                        "LockedUntilUtc".to_owned(),
                        JsonValue::String(format_iso8601_utc(exp_ms)),
                    );
                    if let Ok(hv) = HeaderValue::from_str(&JsonValue::Object(props).to_string()) {
                        resp.headers_mut()
                            .insert(HeaderName::from_static("brokerproperties"), hv);
                    }
                    resp
                }
                Err(err) => sb_error(err),
            },
            _ => xml_error(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
        });
    }

    Some(xml_error(
        StatusCode::NOT_FOUND,
        "unrecognized HTTP data plane path",
    ))
}

fn parse_http_entity(raw: &str) -> Result<(EntityName, SubQueue, String), ServiceBusError> {
    let clean = raw.trim_matches('/');
    let (base, sub_queue) =
        if let Some(prefix) = strip_suffix_ignore_case(clean, "/$deadletterqueue") {
            (prefix, SubQueue::DeadLetter)
        } else if let Some(prefix) = strip_suffix_ignore_case(clean, "/$transferdeadletterqueue") {
            (prefix, SubQueue::TransferDeadLetter)
        } else {
            (clean, SubQueue::Main)
        };

    if let Some((topic_raw, sub_raw)) = split_once_ignore_case(base, "/subscriptions/") {
        let topic = EntityName::parse(topic_raw)?;
        let sub = EntityName::parse(sub_raw)?;
        let path = subscription_storage_path(&topic, &sub);
        let url_path = match sub_queue {
            SubQueue::Main => path.as_str().to_owned(),
            SubQueue::DeadLetter => format!("{}/$deadletterqueue", path.as_str()),
            SubQueue::TransferDeadLetter => {
                format!("{}/$transferdeadletterqueue", path.as_str())
            }
        };
        return Ok((path, sub_queue, url_path));
    }

    let entity = EntityName::parse(base)?;
    let url_path = match sub_queue {
        SubQueue::Main => entity.as_str().to_owned(),
        SubQueue::DeadLetter => format!("{}/$deadletterqueue", entity.as_str()),
        SubQueue::TransferDeadLetter => {
            format!("{}/$transferdeadletterqueue", entity.as_str())
        }
    };
    Ok((entity, sub_queue, url_path))
}

fn build_new_message_from_http(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<NewMessage, ServiceBusError> {
    let mut msg = NewMessage {
        content_type: headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned),
        body: body.to_vec(),
        ..NewMessage::default()
    };

    if let Some(raw_bp) = headers
        .get("brokerproperties")
        .and_then(|v| v.to_str().ok())
    {
        let parsed: JsonValue = serde_json::from_str(raw_bp).map_err(|err| {
            ServiceBusError::InvalidArgument(format!("invalid BrokerProperties JSON: {err}"))
        })?;
        if let Some(obj) = parsed.as_object() {
            if let Some(s) = obj.get("MessageId").and_then(JsonValue::as_str) {
                msg.message_id = Some(s.to_owned());
            }
            if let Some(s) = obj.get("CorrelationId").and_then(JsonValue::as_str) {
                msg.correlation_id = Some(s.to_owned());
            }
            if let Some(s) = obj.get("SessionId").and_then(JsonValue::as_str) {
                msg.session_id = Some(s.to_owned());
            }
            if let Some(s) = obj.get("PartitionKey").and_then(JsonValue::as_str) {
                msg.partition_key = Some(s.to_owned());
            }
            if let Some(s) = obj.get("Label").and_then(JsonValue::as_str) {
                msg.subject = Some(s.to_owned());
            }
            if let Some(s) = obj.get("To").and_then(JsonValue::as_str) {
                msg.to = Some(s.to_owned());
            }
            if let Some(s) = obj.get("ReplyTo").and_then(JsonValue::as_str) {
                msg.reply_to = Some(s.to_owned());
            }
            if let Some(s) = obj.get("ReplyToSessionId").and_then(JsonValue::as_str) {
                msg.reply_to_session_id = Some(s.to_owned());
            }
            if let Some(s) = obj.get("ContentType").and_then(JsonValue::as_str) {
                msg.content_type = Some(s.to_owned());
            }
            if let Some(ttl_secs) = obj.get("TimeToLive").and_then(JsonValue::as_f64)
                && ttl_secs.is_finite()
                && ttl_secs > 0.0
            {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                {
                    msg.ttl_ms = Some((ttl_secs * 1_000.0) as u64);
                }
            }
        }
    }

    for (name, val) in headers {
        let key = name.as_str();
        if is_transport_header(key) {
            continue;
        }
        if let Ok(text) = val.to_str() {
            let unquoted = text
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(text);
            msg.application_properties
                .insert(key.to_owned(), PropertyValue::String(unquoted.to_owned()));
        }
    }

    if msg.message_id.is_none() {
        msg.message_id = Some(generate_http_message_id());
    }

    Ok(msg)
}

fn generate_http_message_id() -> String {
    static FALLBACK_SEQ: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0u8; 16];
    if SystemRandom::new().fill(&mut bytes).is_err() {
        let n = FALLBACK_SEQ.fetch_add(1, Ordering::Relaxed);
        bytes[..8].copy_from_slice(&n.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes[8..].copy_from_slice(&n.wrapping_mul(0xBF58_476D_1CE4_E5B9).to_be_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut hex = String::with_capacity(32);
    for b in bytes {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

fn build_http_message_response(
    status: StatusCode,
    msg: &BrokerMessage,
    base_url: &str,
    entity_url_path: &str,
) -> Response<Body> {
    let mut bp = Map::new();
    bp.insert(
        "SequenceNumber".to_owned(),
        JsonValue::Number(msg.sequence_number.0.into()),
    );
    bp.insert(
        "DeliveryCount".to_owned(),
        JsonValue::Number(msg.delivery_count.into()),
    );
    bp.insert(
        "EnqueuedTimeUtc".to_owned(),
        JsonValue::String(format_iso8601_utc(msg.enqueued_at_ms)),
    );
    bp.insert("State".to_owned(), JsonValue::String("Active".to_owned()));
    let ttl_secs = msg.expires_at_ms.saturating_sub(msg.enqueued_at_ms).max(0) / 1_000;
    bp.insert("TimeToLive".to_owned(), JsonValue::Number(ttl_secs.into()));
    if let Some(token) = msg.lock_token {
        bp.insert(
            "LockToken".to_owned(),
            JsonValue::String(token.to_uuid_string()),
        );
    }
    if let Some(locked_until) = msg.locked_until_ms {
        bp.insert(
            "LockedUntilUtc".to_owned(),
            JsonValue::String(format_iso8601_utc(locked_until)),
        );
    }
    if let Some(s) = &msg.message_id {
        bp.insert("MessageId".to_owned(), JsonValue::String(s.clone()));
    }
    if let Some(s) = &msg.correlation_id {
        bp.insert("CorrelationId".to_owned(), JsonValue::String(s.clone()));
    }
    if let Some(s) = &msg.session_id {
        bp.insert("SessionId".to_owned(), JsonValue::String(s.clone()));
    }
    if let Some(s) = &msg.subject {
        bp.insert("Label".to_owned(), JsonValue::String(s.clone()));
    }
    if let Some(s) = &msg.to {
        bp.insert("To".to_owned(), JsonValue::String(s.clone()));
    }
    if let Some(s) = &msg.reply_to {
        bp.insert("ReplyTo".to_owned(), JsonValue::String(s.clone()));
    }

    let mut builder = Response::builder().status(status);
    let ct = msg
        .content_type
        .as_deref()
        .unwrap_or("application/octet-stream");
    builder = builder.header(header::CONTENT_TYPE, ct);
    builder = builder.header("BrokerProperties", JsonValue::Object(bp).to_string());
    if let Some(token) = msg.lock_token {
        let loc = format!(
            "{base_url}/{entity_url_path}/messages/{}/{}",
            msg.sequence_number.0,
            token.to_uuid_string()
        );
        builder = builder.header(header::LOCATION, loc);
    }
    for (k, v) in &msg.application_properties {
        if let Ok(hn) = HeaderName::from_bytes(k.as_bytes()) {
            let formatted = match v {
                PropertyValue::String(s) => format!("\"{s}\""),
                PropertyValue::Int(i) => i.to_string(),
                PropertyValue::Float(f) => f.to_string(),
                PropertyValue::Bool(b) => b.to_string(),
                PropertyValue::Null => "null".to_owned(),
                PropertyValue::TimestampMs(ms) => format!("\"{}\"", format_iso8601_utc(*ms)),
                PropertyValue::Uuid(u) => format!("\"{}\"", LockToken(*u).to_uuid_string()),
                PropertyValue::Binary(b) => format!("{b:02x?}"),
            };
            if let Ok(hv) = HeaderValue::from_str(&formatted) {
                builder = builder.header(hn, hv);
            }
        }
    }

    builder
        .body(Body::from(msg.body.clone()))
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

fn is_transport_header(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "content-length"
            | "content-type"
            | "authorization"
            | "user-agent"
            | "accept"
            | "accept-encoding"
            | "connection"
            | "transfer-encoding"
            | "expect"
            | "brokerproperties"
            | "if-match"
            | "if-none-match"
            | "date"
    ) || name.starts_with("x-ms-")
}

fn resolve_base_url(headers: &HeaderMap, is_tls: bool) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("127.0.0.1:10041");
    let scheme = if is_tls { "https" } else { "http" };
    format!("{scheme}://{host}")
}

fn with_xml_decl(entry: &str) -> String {
    format!(r#"<?xml version="1.0" encoding="utf-8"?>{entry}"#)
}

fn xml_ok(status: StatusCode, content_type: &str, body: String) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

pub(crate) fn xml_error(status: StatusCode, detail: &str) -> Response<Body> {
    xml_ok(
        status,
        CONTENT_TYPE_XML,
        render_error_xml(status.as_u16(), detail),
    )
}

fn empty_response(status: StatusCode) -> Response<Body> {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn sb_error(err: ServiceBusError) -> Response<Body> {
    let status = match &err {
        ServiceBusError::InvalidEntityName(_) | ServiceBusError::InvalidArgument(_) => {
            StatusCode::BAD_REQUEST
        }
        ServiceBusError::EntityNotFound(_) | ServiceBusError::MessageNotFound(_) => {
            StatusCode::NOT_FOUND
        }
        ServiceBusError::EntityAlreadyExists(_) => StatusCode::CONFLICT,
        ServiceBusError::MessageLockLost(_) | ServiceBusError::SessionLockLost(_) => {
            StatusCode::GONE
        }
        ServiceBusError::SessionCannotBeLocked(_) => StatusCode::CONFLICT,
        ServiceBusError::QuotaExceeded(_) => StatusCode::FORBIDDEN,
        ServiceBusError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
        ServiceBusError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    xml_error(status, &err.to_string())
}

fn parse_paging(query: &BTreeMap<String, String>) -> (usize, usize) {
    let skip = query
        .get("$skip")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let top = query
        .get("$top")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(100)
        .min(1_000);
    (skip, top)
}

pub(crate) fn parse_query(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k).to_ascii_lowercase(), percent_decode(v));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn split_once_ignore_case<'a>(
    value: &'a str,
    needle: &str,
) -> Option<(&'a str, &'a str)> {
    let lower = value.to_ascii_lowercase();
    let needle_lower = needle.to_ascii_lowercase();
    let idx = lower.find(&needle_lower)?;
    Some((&value[..idx], &value[idx + needle.len()..]))
}

fn strip_suffix_ignore_case<'a>(value: &'a str, suffix: &str) -> Option<&'a str> {
    if value.len() < suffix.len() {
        return None;
    }
    let split = value.len() - suffix.len();
    if value.is_char_boundary(split) && value[split..].eq_ignore_ascii_case(suffix) {
        Some(&value[..split])
    } else {
        None
    }
}

// Keep unused-import lint clean for SequenceNumber if only parsed via i64.
const _: fn(i64) -> SequenceNumber = SequenceNumber;

fn required_http_operation(method: &Method, path: &str) -> Operation {
    if strip_suffix_ignore_case(path, "/messages").is_some() && *method == Method::POST {
        return Operation::Send;
    }
    if split_once_ignore_case(path, "/messages/").is_some() {
        return Operation::Listen;
    }
    Operation::Manage
}

fn auth_error_response(err: AuthFailure, base_url: &str) -> Response<Body> {
    match err {
        AuthFailure::Unauthorized(reason) => {
            let auth_uri = format!("{base_url}/azbus-local-tenant");
            let challenge = azuniverse_identity::BearerChallenge::new(
                azuniverse_identity::ChallengeStyle::Quoted,
            )
            .param("authorization_uri", &auth_uri)
            .and_then(|c| c.param("resource_id", "https://servicebus.azure.net"))
            .map_or_else(|_| "Bearer".to_owned(), |c| c.to_string());
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(header::CONTENT_TYPE, CONTENT_TYPE_XML)
                .header(header::WWW_AUTHENTICATE, challenge)
                .body(Body::from(render_error_xml(401, reason)))
                .unwrap_or_else(|_| empty_response(StatusCode::UNAUTHORIZED))
        }
        AuthFailure::Forbidden(reason) => xml_error(StatusCode::FORBIDDEN, reason),
    }
}
