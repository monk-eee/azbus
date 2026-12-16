//! Load & latency benchmark suite for Azbus built directly on `azuniverse-bench` (`=0.2.1`).
//!
//! Run with:
//! `cargo run --release --locked -p azbus --example bench`

use azbus::store::BrokerStore;
use azbus::wire::{
    EntityName, NewMessage, PropertyValue, QueueConfig, ReceiveMode, RuleConfig, RuleFilterSpec,
    SubQueue, SubscriptionConfig, TopicConfig,
};
use azuniverse_bench::{Operation, RunConfig, process_rss_bytes, run};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let iterations: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1_000);
    let concurrency: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);

    let boot = BootOptions::new("azbus-bench");
    let report = block_on_with(&boot, |_| async move {
        let store = BrokerStore::open(Location::Memory, Arc::new(SystemClock), exec::spawner())
            .await
            .map_err(|e| e.to_string())?;
        let queue = EntityName::parse("bench-q").map_err(|e| e.to_string())?;
        store
            .ensure_queue(QueueConfig::new(queue.clone()))
            .await
            .map_err(|e| e.to_string())?;

        let topic = EntityName::parse("bench-t").map_err(|e| e.to_string())?;
        let sub = EntityName::parse("bench-sub").map_err(|e| e.to_string())?;
        store
            .ensure_topic(TopicConfig::new(topic.clone()))
            .await
            .map_err(|e| e.to_string())?;
        store
            .ensure_subscription(SubscriptionConfig::new(topic.clone(), sub.clone()), false)
            .await
            .map_err(|e| e.to_string())?;
        store
            .upsert_rule(
                topic.clone(),
                sub,
                RuleConfig {
                    name: "sql-bench".to_owned(),
                    filter: RuleFilterSpec::Sql {
                        expression: "priority >= 2 AND region = 'apac'".to_owned(),
                    },
                    action_sql: Some("SET routed = 'bench'".to_owned()),
                },
            )
            .await
            .map_err(|e| e.to_string())?;

        let cfg = RunConfig {
            concurrency,
            warmup_per_worker: 25,
            max_iterations: iterations,
            max_duration: Duration::from_secs(30),
        };

        // 1. Queue enqueue benchmark.
        let s_enq = store.clone();
        let q_enq = queue.clone();
        let enqueue_report = run(cfg, move |op: Operation| {
            let store = s_enq.clone();
            let q = q_enq.clone();
            async move {
                let msg = NewMessage {
                    message_id: Some(format!("enq-{}-{}", op.worker, op.iteration)),
                    body: vec![b'a'; 256],
                    ..NewMessage::default()
                };
                store.enqueue(q, vec![msg]).await.map(|_| ())
            }
        })
        .await
        .map_err(|e| e.to_string())?;

        // 2. Queue receive-and-delete benchmark.
        let s_rec = store.clone();
        let q_rec = queue.clone();
        let receive_report = run(cfg, move |_op: Operation| {
            let store = s_rec.clone();
            let q = q_rec.clone();
            async move {
                store
                    .receive(q, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 1)
                    .await
                    .map(|_| ())
            }
        })
        .await
        .map_err(|e| e.to_string())?;

        // 3. Topic SQL-92 filter + action fan-out benchmark.
        let s_top = store.clone();
        let t_pub = topic.clone();
        let topic_report = run(cfg, move |op: Operation| {
            let store = s_top.clone();
            let t = t_pub.clone();
            async move {
                let mut msg = NewMessage {
                    message_id: Some(format!("top-{}-{}", op.worker, op.iteration)),
                    body: vec![b'b'; 256],
                    ..NewMessage::default()
                };
                msg.application_properties
                    .insert("priority".to_owned(), PropertyValue::Int(3));
                msg.application_properties.insert(
                    "region".to_owned(),
                    PropertyValue::String("apac".to_owned()),
                );
                store.publish_to_topic(t, vec![msg]).await.map(|_| ())
            }
        })
        .await
        .map_err(|e| e.to_string())?;

        let rss_bytes = process_rss_bytes(std::process::id());
        Ok::<_, String>(json!({
            "product": "azbus",
            "iterations": iterations,
            "concurrency": concurrency,
            "rss_bytes": rss_bytes,
            "queue_enqueue": enqueue_report,
            "queue_receive_and_delete": receive_report,
            "topic_sql92_fanout": topic_report,
        }))
    })
    .map_err(|e| e.to_string())??;

    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
