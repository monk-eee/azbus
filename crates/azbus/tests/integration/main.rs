//! Unified Azbus integration test harness (single linked binary for fast CI and low memory).

#![allow(clippy::expect_used)] // Test assertions may panic on unexpected fixture failure.

mod admin_peek;
mod amqp_cassettes;
mod amqp_spike;
mod atompub_and_http;
mod auth_and_ms_config;
mod autoforward;
mod conformance_and_events;
mod fault_injection;
mod host_registration;
mod http_guard;
mod partial_frames;
mod quotas_and_autodelete;
mod sessions_and_dedup;
mod store_lifecycle;
mod topics_and_rules;
mod transactions;
mod websockets_and_tls;
