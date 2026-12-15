#![allow(clippy::expect_used)] // Test assertions may panic on unexpected cassette failure.

use azbus::cassette::{AmqpCassette, assert_cassette_sanitized, replay_cassette};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use std::path::PathBuf;

#[test]
fn replays_all_sanitized_sdk_amqp_cassettes_offline() {
    let cassettes_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("tests")
        .join("cassettes");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&cassettes_dir)
        .expect("read tests/cassettes directory")
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.extension().and_then(|s| s.to_str()) == Some("json"))
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "expected at least one recorded cassette in {}",
        cassettes_dir.display()
    );

    block_on_with(
        &BootOptions::new("azbus-cassette-replay"),
        move |_| async move {
            for path in files {
                let cassette = AmqpCassette::load(&path)
                    .unwrap_or_else(|e| panic!("failed to load {}: {e}", path.display()));
                assert_cassette_sanitized(&cassette)
                    .unwrap_or_else(|e| panic!("unsanitized cassette {}: {e}", path.display()));
                replay_cassette(&cassette)
                    .await
                    .unwrap_or_else(|e| panic!("replay failed for {}: {e}", path.display()));
            }
        },
    )
    .expect("arty block_on");
}
