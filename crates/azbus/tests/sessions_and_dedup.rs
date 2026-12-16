#![allow(clippy::expect_used)] // Test assertions may panic on unexpected broker failure.

use azbus::seed::apply_seed_str;
use azbus::store::BrokerStore;
use azbus::wire::{EntityName, NewMessage, ReceiveMode, ServiceBusError, SubQueue};
use azuniverse_clock::{Clock, TestClock, parse_duration, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::sync::Arc;

#[test]
fn duplicate_detection_window_and_session_locks_driven_by_test_clock() {
    let seed = r#"
[[queues]]
name = "dedup-q"
requires_duplicate_detection = true
duplicate_detection_history_time_window = "PT1M"

[[queues]]
name = "session-q"
requires_session = true
lock_duration = "PT30S"
"#;

    let clock = Arc::new(TestClock::frozen(
        parse_instant("2026-07-01T00:00:00Z").expect("instant"),
    ));
    let clock_test = Arc::clone(&clock);
    block_on_with(
        &BootOptions::new("azbus-sessions-dedup-test"),
        move |_| async move {
            let clock_dyn: Arc<dyn Clock> = clock_test.clone();
            let store = BrokerStore::open(Location::Memory, clock_dyn, exec::spawner())
                .await
                .expect("open store");
            apply_seed_str(&store, seed).await.expect("apply seed");

            // 1. Duplicate detection: same message_id inside 1m window silently ignored; after 60s accepted.
            let dedup_q = EntityName::parse("dedup-q").expect("dedup-q");
            let first = store
                .enqueue(
                    dedup_q.clone(),
                    vec![
                        NewMessage {
                            message_id: Some("dup-1".to_owned()),
                            body: b"v1".to_vec(),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            message_id: Some("dup-1".to_owned()),
                            body: b"v1-dup".to_vec(),
                            ..NewMessage::default()
                        },
                    ],
                )
                .await
                .expect("enqueue dedup");
            assert_eq!(first.len(), 1);

            clock_test.advance(parse_duration("PT61S").expect("61s"));
            let after_window = store
                .enqueue(
                    dedup_q.clone(),
                    vec![NewMessage {
                        message_id: Some("dup-1".to_owned()),
                        body: b"v2-after-window".to_vec(),
                        ..NewMessage::default()
                    }],
                )
                .await
                .expect("enqueue after window");
            assert_eq!(after_window.len(), 1);

            let received = store
                .receive(dedup_q, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 10)
                .await
                .expect("receive dedup");
            assert_eq!(received.len(), 2);
            assert_eq!(received[0].body, b"v1");
            assert_eq!(received[1].body, b"v2-after-window");

            // 2. Session queue rejects messages missing SessionId.
            let sess_q = EntityName::parse("session-q").expect("session-q");
            assert!(matches!(
                store
                    .enqueue(
                        sess_q.clone(),
                        vec![NewMessage {
                            body: b"no-session".to_vec(),
                            ..NewMessage::default()
                        }]
                    )
                    .await,
                Err(ServiceBusError::InvalidArgument(_))
            ));

            // 3. Enqueue messages across two sessions (`s-1` and `s-2`).
            store
                .enqueue(
                    sess_q.clone(),
                    vec![
                        NewMessage {
                            session_id: Some("s-1".to_owned()),
                            body: b"s1-msg1".to_vec(),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            session_id: Some("s-2".to_owned()),
                            body: b"s2-msg1".to_vec(),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            session_id: Some("s-1".to_owned()),
                            body: b"s1-msg2".to_vec(),
                            ..NewMessage::default()
                        },
                    ],
                )
                .await
                .expect("enqueue sessions");

            // 4. Exclusive lock acquisition, contention, accept-next, state, renew, release.
            let (locked_sid, until_1) = store
                .acquire_session_lock(sess_q.clone(), None, "conn-1".to_owned())
                .await
                .expect("accept next session");
            assert_eq!(locked_sid, "s-1");

            // Second owner attempting to lock `s-1` fails with SessionCannotBeLocked.
            assert!(matches!(
                store
                    .acquire_session_lock(
                        sess_q.clone(),
                        Some("s-1".to_owned()),
                        "conn-2".to_owned()
                    )
                    .await,
                Err(ServiceBusError::SessionCannotBeLocked(_))
            ));

            // Second owner requesting accept-next gets `s-2` cleanly!
            let (second_sid, _) = store
                .acquire_session_lock(sess_q.clone(), None, "conn-2".to_owned())
                .await
                .expect("accept next s-2");
            assert_eq!(second_sid, "s-2");

            // Session-scoped receive for `s-1` returns ONLY `s-1` messages in FIFO order.
            let s1_msgs = store
                .receive_for_session(
                    sess_q.clone(),
                    SubQueue::Main,
                    "s-1".to_owned(),
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("recv s-1");
            assert_eq!(s1_msgs.len(), 2);
            assert_eq!(s1_msgs[0].body, b"s1-msg1");
            assert_eq!(s1_msgs[1].body, b"s1-msg2");

            // Session state get/set + renew lock + list_sessions.
            assert_eq!(
                store
                    .get_session_state(sess_q.clone(), "s-1".to_owned())
                    .await
                    .expect("get empty state"),
                None
            );
            store
                .set_session_state(sess_q.clone(), "s-1".to_owned(), Some(b"cursor=2".to_vec()))
                .await
                .expect("set state");
            assert_eq!(
                store
                    .get_session_state(sess_q.clone(), "s-1".to_owned())
                    .await
                    .expect("get state"),
                Some(b"cursor=2".to_vec())
            );

            clock_test.advance(parse_duration("PT10S").expect("10s"));
            let extended = store
                .renew_session_lock(sess_q.clone(), "s-1".to_owned())
                .await
                .expect("renew session lock");
            assert!(extended > until_1);

            let listed = store
                .list_sessions(sess_q.clone(), 0, 10)
                .await
                .expect("list sessions");
            assert_eq!(listed, vec!["s-1".to_owned(), "s-2".to_owned()]);

            // Releasing `s-1` lets `conn-2` acquire it immediately.
            store
                .release_session_lock(sess_q.clone(), "s-1".to_owned(), "conn-1".to_owned())
                .await
                .expect("release s-1");
            let (reacquired, _) = store
                .acquire_session_lock(sess_q, Some("s-1".to_owned()), "conn-2".to_owned())
                .await
                .expect("reacquire s-1");
            assert_eq!(reacquired, "s-1");
        },
    )
    .expect("arty block_on");
}
