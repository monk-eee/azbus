#![allow(clippy::expect_used)] // Test assertions may panic on unexpected broker failure.

use azbus::seed::apply_seed_str;
use azbus::store::BrokerStore;
use azbus::wire::{EntityName, NewMessage, PropertyValue, ReceiveMode, SubQueue};
use azuniverse_clock::{Clock, TestClock, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::sync::Arc;

#[test]
fn autoforward_chains_dlq_forwarding_and_transfer_dlq_loop_protection() {
    let seed = r#"
[[queues]]
name = "ingress"
forward_to = "final-dest"

[[queues]]
name = "final-dest"

[[queues]]
name = "work"
max_delivery_count = 1
forward_dead_lettered_messages_to = "dlq-audit"

[[queues]]
name = "dlq-audit"

[[queues]]
name = "loop-a"
forward_to = "loop-b"

[[queues]]
name = "loop-b"
forward_to = "loop-a"

[[queues]]
name = "dangling"
forward_to = "nonexistent-target"

[[topics]]
name = "events"

  [[topics.subscriptions]]
  name = "routed"
  forward_to = "final-dest"

    [[topics.subscriptions.rules]]
    name = "high-only"
    sql_filter = "priority >= 3"
    sql_action = "SET routed_from = 'events/routed'"
"#;

    let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
        parse_instant("2026-06-01T00:00:00Z").expect("instant"),
    ));
    block_on_with(
        &BootOptions::new("azbus-forward-test"),
        move |_| async move {
            let store = BrokerStore::open(Location::Memory, clock, exec::spawner())
                .await
                .expect("open store");
            apply_seed_str(&store, seed).await.expect("apply seed");

            // 1. Queue -> Queue auto-forward.
            store
                .enqueue(
                    EntityName::parse("ingress").expect("ingress"),
                    vec![NewMessage {
                        message_id: Some("fwd-1".to_owned()),
                        body: b"from-ingress".to_vec(),
                        ..NewMessage::default()
                    }],
                )
                .await
                .expect("enqueue ingress");

            // 2. Topic -> Subscription (SQL-92 filter + action) -> Queue auto-forward.
            let mut evt = NewMessage {
                message_id: Some("fwd-2".to_owned()),
                body: b"from-topic-sub".to_vec(),
                ..NewMessage::default()
            };
            evt.application_properties
                .insert("priority".to_owned(), PropertyValue::Int(5));
            store
                .publish_to_topic(EntityName::parse("events").expect("events"), vec![evt])
                .await
                .expect("publish events");

            let dest_msgs = store
                .receive(
                    EntityName::parse("final-dest").expect("final-dest"),
                    SubQueue::Main,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("receive final-dest");
            assert_eq!(dest_msgs.len(), 2);
            assert_eq!(dest_msgs[0].body, b"from-ingress");
            assert_eq!(dest_msgs[1].body, b"from-topic-sub");
            assert_eq!(
                dest_msgs[1].application_properties.get("routed_from"),
                Some(&PropertyValue::String("events/routed".to_owned()))
            );

            // 3. Dead-letter auto-forwarding (`work` -> `dlq-audit`) preserving DeadLetterReason.
            let work_q = EntityName::parse("work").expect("work");
            store
                .enqueue(
                    work_q.clone(),
                    vec![NewMessage {
                        message_id: Some("poison-1".to_owned()),
                        body: b"bad".to_vec(),
                        ..NewMessage::default()
                    }],
                )
                .await
                .expect("enqueue work");
            let work_rx = store
                .receive(work_q.clone(), SubQueue::Main, ReceiveMode::PeekLock, 1)
                .await
                .expect("recv work");
            store
                .dead_letter(
                    work_q,
                    SubQueue::Main,
                    work_rx[0].lock_token.expect("tok"),
                    "ValidationError".to_owned(),
                    "Schema mismatch".to_owned(),
                )
                .await
                .expect("dead_letter work");

            let audit_msgs = store
                .receive(
                    EntityName::parse("dlq-audit").expect("dlq-audit"),
                    SubQueue::Main,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("recv dlq-audit");
            assert_eq!(audit_msgs.len(), 1);
            assert_eq!(audit_msgs[0].body, b"bad");
            assert_eq!(
                audit_msgs[0].dead_letter_reason.as_deref(),
                Some("ValidationError")
            );

            // 4. Auto-forward cycle (`loop-a` <-> `loop-b`) exceeds 4 hops -> `$transferdeadletterqueue`.
            let loop_a = EntityName::parse("loop-a").expect("loop-a");
            store
                .enqueue(
                    loop_a.clone(),
                    vec![NewMessage {
                        message_id: Some("cycle-1".to_owned()),
                        body: b"cyclic".to_vec(),
                        ..NewMessage::default()
                    }],
                )
                .await
                .expect("enqueue loop-a");
            let tdlq_loop = store
                .receive(
                    loop_a,
                    SubQueue::TransferDeadLetter,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("recv loop transfer dlq");
            assert_eq!(tdlq_loop.len(), 1);
            assert_eq!(
                tdlq_loop[0].dead_letter_reason.as_deref(),
                Some("TransferHopCountExceeded")
            );

            // 5. Missing forward target -> `$transferdeadletterqueue`.
            let dangling = EntityName::parse("dangling").expect("dangling");
            store
                .enqueue(
                    dangling.clone(),
                    vec![NewMessage {
                        message_id: Some("missing-1".to_owned()),
                        body: b"orphan".to_vec(),
                        ..NewMessage::default()
                    }],
                )
                .await
                .expect("enqueue dangling");
            let tdlq_missing = store
                .receive(
                    dangling,
                    SubQueue::TransferDeadLetter,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("recv dangling transfer dlq");
            assert_eq!(tdlq_missing.len(), 1);
            assert_eq!(
                tdlq_missing[0].dead_letter_reason.as_deref(),
                Some("TransferDestinationNotFound")
            );
        },
    )
    .expect("arty block_on");
}
