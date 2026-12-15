#![allow(clippy::expect_used)] // Test assertions may panic on unexpected broker failure.

use azbus::seed::apply_seed_str;
use azbus::store::BrokerStore;
use azbus::wire::{
    EntityName, NewMessage, PropertyValue, ReceiveMode, RuleConfig, RuleFilterSpec, SubQueue,
    subscription_storage_path,
};
use azuniverse_clock::{Clock, TestClock, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::sync::Arc;

#[test]
fn topic_fanout_sql92_filters_actions_correlation_and_filter_exception_dlq() {
    let seed = r#"
[[topics]]
name = "events"
default_message_ttl = "PT1H"

  [[topics.subscriptions]]
  name = "all"

  [[topics.subscriptions]]
  name = "urgent"
  lock_duration = "PT30S"

    [[topics.subscriptions.rules]]
    name = "urgent-apac"
    sql_filter = "priority >= 3 AND user.region = 'apac'"
    sql_action = "SET processed_by = 'urgent-sub'; SET sys.Label = 'order.urgent'"

  [[topics.subscriptions]]
  name = "gold-orders"

    [[topics.subscriptions.rules]]
    name = "gold-corr"
    [topics.subscriptions.rules.correlation_filter]
    subject = "order.created"
    properties = { tier = "gold" }

  [[topics.subscriptions]]
  name = "broken-filter"
  dead_lettering_on_filter_evaluation_exceptions = true

    [[topics.subscriptions.rules]]
    name = "div-zero"
    sql_filter = "1 / 0 = 1"
"#;

    let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
        parse_instant("2026-06-01T00:00:00Z").expect("instant"),
    ));
    block_on_with(
        &BootOptions::new("azbus-topics-test"),
        move |_| async move {
            let store = BrokerStore::open(Location::Memory, clock, exec::spawner())
                .await
                .expect("open store");
            apply_seed_str(&store, seed).await.expect("apply seed");

            let topic = EntityName::parse("events").expect("topic");

            let mut m1 = NewMessage {
                message_id: Some("e-1".to_owned()),
                subject: Some("order.created".to_owned()),
                body: b"urgent-apac-gold".to_vec(),
                ..NewMessage::default()
            };
            m1.application_properties.insert(
                "region".to_owned(),
                PropertyValue::String("apac".to_owned()),
            );
            m1.application_properties
                .insert("priority".to_owned(), PropertyValue::Int(5));
            m1.application_properties
                .insert("tier".to_owned(), PropertyValue::String("gold".to_owned()));

            let mut m2 = NewMessage {
                message_id: Some("e-2".to_owned()),
                subject: Some("order.created".to_owned()),
                body: b"low-emea-silver".to_vec(),
                ..NewMessage::default()
            };
            m2.application_properties.insert(
                "region".to_owned(),
                PropertyValue::String("emea".to_owned()),
            );
            m2.application_properties
                .insert("priority".to_owned(), PropertyValue::Int(1));
            m2.application_properties.insert(
                "tier".to_owned(),
                PropertyValue::String("silver".to_owned()),
            );

            store
                .publish_to_topic(topic.clone(), vec![m1, m2])
                .await
                .expect("publish");

            // 1. `all` receives both copies independently.
            let all_path =
                subscription_storage_path(&topic, &EntityName::parse("all").expect("all"));
            let all_msgs = store
                .receive(all_path, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 10)
                .await
                .expect("receive all");
            assert_eq!(all_msgs.len(), 2);

            // 2. `urgent` receives only m1 with SQL rule action mutations applied.
            let urgent_path =
                subscription_storage_path(&topic, &EntityName::parse("urgent").expect("urgent"));
            let urgent_msgs = store
                .receive(
                    urgent_path.clone(),
                    SubQueue::Main,
                    ReceiveMode::PeekLock,
                    10,
                )
                .await
                .expect("receive urgent");
            assert_eq!(urgent_msgs.len(), 1);
            assert_eq!(urgent_msgs[0].body, b"urgent-apac-gold");
            assert_eq!(urgent_msgs[0].subject.as_deref(), Some("order.urgent"));
            assert_eq!(
                urgent_msgs[0].application_properties.get("processed_by"),
                Some(&PropertyValue::String("urgent-sub".to_owned()))
            );
            store
                .complete(
                    urgent_path,
                    SubQueue::Main,
                    urgent_msgs[0].lock_token.expect("lock token"),
                )
                .await
                .expect("complete subscription msg");

            // 3. `gold-orders` correlation subscription receives only m1.
            let gold_path = subscription_storage_path(
                &topic,
                &EntityName::parse("gold-orders").expect("gold-orders"),
            );
            let gold_msgs = store
                .receive(gold_path, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 10)
                .await
                .expect("receive gold");
            assert_eq!(gold_msgs.len(), 1);
            assert_eq!(gold_msgs[0].message_id.as_deref(), Some("e-1"));

            // 4. `broken-filter` routes filter-evaluation exceptions to its $deadletterqueue.
            let broken_path = subscription_storage_path(
                &topic,
                &EntityName::parse("broken-filter").expect("broken-filter"),
            );
            let dlq_msgs = store
                .receive(
                    broken_path,
                    SubQueue::DeadLetter,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("receive broken dlq");
            assert_eq!(dlq_msgs.len(), 2);
            assert_eq!(
                dlq_msgs[0].dead_letter_reason.as_deref(),
                Some("FilterEvaluationException")
            );

            // 5. Rule CRUD: upsert, list, remove.
            let sub_urgent = EntityName::parse("urgent").expect("urgent");
            store
                .upsert_rule(
                    topic.clone(),
                    sub_urgent.clone(),
                    RuleConfig {
                        name: "vip-extra".to_owned(),
                        filter: RuleFilterSpec::Sql {
                            expression: "tier = 'platinum'".to_owned(),
                        },
                        action_sql: None,
                    },
                )
                .await
                .expect("upsert rule");
            let rules = store
                .list_rules(topic.clone(), sub_urgent.clone())
                .await
                .expect("list rules");
            assert_eq!(rules.len(), 2);
            store
                .remove_rule(topic, sub_urgent, "vip-extra".to_owned())
                .await
                .expect("remove rule");
        },
    )
    .expect("arty block_on");
}
