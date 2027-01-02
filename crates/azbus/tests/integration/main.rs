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
mod http_properties;
mod partial_frames;
mod private_files;
mod quotas_and_autodelete;
mod random_framing;
mod sessions_and_dedup;
mod store_lifecycle;
mod test_clock;
mod topics_and_rules;
mod transactions;
#[cfg(windows)]
mod version_resource;
mod websockets_and_tls;

use azuniverse_runtime::{AdminToken, AdminTokenSource, LogFormat, LogSettings, RuntimeConfig};
use std::net::Ipv4Addr;

const TEST_ADMIN_TOKEN: &str = "synthetic-azbus-admin-test-token-only";

fn test_runtime() -> RuntimeConfig {
    RuntimeConfig {
        product: "azbus".to_owned(),
        bind: Ipv4Addr::LOCALHOST.into(),
        admin_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        admin_bind: None,
        admin_token: AdminTokenSource::Variable {
            name: "AZBUS_ADMIN_TOKEN".to_owned(),
            token: AdminToken::parse(TEST_ADMIN_TOKEN).expect("fixture token"),
        },
        location: None,
        seed: None,
        test_clock: Default::default(),
        fault_injection: false,
        fault_seed: None,
        seismograph_monitor: false,
        log: LogSettings {
            level: azuniverse_runtime::LevelFilter::WARN,
            format: LogFormat::Text,
            file: None,
        },
    }
}

/// A test file that isn't listed above compiles nowhere and silently tests nothing.
#[test]
fn every_test_file_is_listed_here() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/integration");
    for entry in std::fs::read_dir(folder).expect("test folder") {
        let name = entry.expect("entry").file_name();
        let name = name.to_str().expect("UTF-8 name");
        if let Some(module) = name.strip_suffix(".rs").filter(|module| *module != "main") {
            let line = format!("mod {module};");
            let listed = include_str!("main.rs").lines().any(|other| other == line);
            assert!(listed, "add `{line}` to main.rs");
        }
    }
}
