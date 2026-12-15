#![allow(clippy::expect_used)] // Test assertions may panic on unexpected store failure.

use azbus::store::BrokerStore;
use azbus::wire::{
    EntityName, NewMessage, QueueConfig, ReceiveMode, SequenceNumber, ServiceBusError, SubQueue,
};
use azuniverse_clock::{Clock, TestClock, parse_duration, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::{DiskLayout, Location};
use std::sync::Arc;

#[test]
fn enqueue_peek_lock_complete_and_clock_driven_lock_expiry() {
    let clock = Arc::new(TestClock::frozen(
        parse_instant("2026-01-01T00:00:00Z").expect("instant"),
    ));
    let clock_for_test = Arc::clone(&clock);
    block_on_with(&BootOptions::new("azbus-store-test"), move |_| async move {
        let store = BrokerStore::open(Location::Memory, clock_for_test.clone(), exec::spawner())
            .await
            .expect("open store");
        let queue = EntityName::parse("orders").expect("queue name");
        let mut cfg = QueueConfig::new(queue.clone());
        cfg.lock_duration_ms = 30_000;
        cfg.max_delivery_count = 2;
        cfg.dead_letter_on_expiration = true;
        store.ensure_queue(cfg).await.expect("ensure queue");

        let seqs = store
            .enqueue(
                queue.clone(),
                vec![
                    NewMessage {
                        message_id: Some("m-1".to_owned()),
                        body: b"first".to_vec(),
                        ..NewMessage::default()
                    },
                    NewMessage {
                        message_id: Some("m-2".to_owned()),
                        body: b"second".to_vec(),
                        ttl_ms: Some(10_000),
                        ..NewMessage::default()
                    },
                ],
            )
            .await
            .expect("enqueue");
        assert_eq!(seqs, vec![SequenceNumber(1), SequenceNumber(2)]);

        let batch1 = store
            .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 1)
            .await
            .expect("receive 1");
        assert_eq!(batch1.len(), 1);
        assert_eq!(batch1[0].delivery_count, 1);
        let token1 = batch1[0].lock_token.expect("lock token");

        clock_for_test.advance(parse_duration("PT30S").expect("30s"));

        assert!(matches!(
            store.complete(queue.clone(), SubQueue::Main, token1).await,
            Err(ServiceBusError::MessageLockLost(_))
        ));

        let batch2 = store
            .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 5)
            .await
            .expect("receive 2");
        assert_eq!(batch2.len(), 1);
        assert_eq!(batch2[0].message_id.as_deref(), Some("m-1"));
        assert_eq!(batch2[0].delivery_count, 2);
        let token2 = batch2[0].lock_token.expect("token 2");
        store
            .abandon(queue.clone(), SubQueue::Main, token2)
            .await
            .expect("abandon to dlq");

        let dlq = store
            .receive(
                queue.clone(),
                SubQueue::DeadLetter,
                ReceiveMode::ReceiveAndDelete,
                10,
            )
            .await
            .expect("dlq receive");
        assert_eq!(dlq.len(), 2);
        assert_eq!(
            dlq[0].dead_letter_reason.as_deref(),
            Some("MaxDeliveryCountExceeded")
        );
        assert_eq!(
            dlq[1].dead_letter_reason.as_deref(),
            Some("TTLExpiredException")
        );
    })
    .expect("arty block_on");
}

#[test]
fn peek_renew_defer_schedule_and_cancel_driven_by_test_clock() {
    let clock = Arc::new(TestClock::frozen(
        parse_instant("2026-06-01T12:00:00Z").expect("instant"),
    ));
    let clock_for_test = Arc::clone(&clock);
    block_on_with(
        &BootOptions::new("azbus-mgmt-store-test"),
        move |_| async move {
            let store =
                BrokerStore::open(Location::Memory, clock_for_test.clone(), exec::spawner())
                    .await
                    .expect("open store");
            let queue = EntityName::parse("jobs").expect("jobs");
            let mut cfg = QueueConfig::new(queue.clone());
            cfg.lock_duration_ms = 20_000;
            store.ensure_queue(cfg).await.expect("ensure queue");

            let t0 = clock_for_test.now_millis();
            // Enqueue 1 immediate message + 2 scheduled messages (+60s).
            let seqs = store
                .enqueue(
                    queue.clone(),
                    vec![
                        NewMessage {
                            message_id: Some("now-1".to_owned()),
                            body: b"immediate".to_vec(),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            message_id: Some("later-keep".to_owned()),
                            body: b"keep".to_vec(),
                            scheduled_enqueue_ms: Some(t0 + 60_000),
                            ..NewMessage::default()
                        },
                        NewMessage {
                            message_id: Some("later-cancel".to_owned()),
                            body: b"cancel".to_vec(),
                            scheduled_enqueue_ms: Some(t0 + 60_000),
                            ..NewMessage::default()
                        },
                    ],
                )
                .await
                .expect("enqueue");
            assert_eq!(
                seqs,
                vec![SequenceNumber(1), SequenceNumber(2), SequenceNumber(3)]
            );

            // Cancel sequence 3 before it fires.
            store
                .cancel_scheduled(queue.clone(), vec![SequenceNumber(3)])
                .await
                .expect("cancel scheduled");
            assert!(matches!(
                store
                    .cancel_scheduled(queue.clone(), vec![SequenceNumber(3)])
                    .await,
                Err(ServiceBusError::MessageNotFound(SequenceNumber(3)))
            ));

            // Peek sees remaining 2 messages without locking.
            let peeked = store
                .peek(queue.clone(), SubQueue::Main, SequenceNumber(1), 10)
                .await
                .expect("peek");
            assert_eq!(peeked.len(), 2);

            // Receive only gets immediate message (scheduled one is not due yet).
            let r1 = store
                .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 10)
                .await
                .expect("receive");
            assert_eq!(r1.len(), 1);
            assert_eq!(r1[0].sequence_number, SequenceNumber(1));
            let tok = r1[0].lock_token.expect("token");

            // Advance 15s and renew lock -> extends expiry past original 20s mark.
            clock_for_test.advance(parse_duration("PT15S").expect("15s"));
            let extended = store
                .renew_lock(queue.clone(), SubQueue::Main, tok)
                .await
                .expect("renew lock");
            assert_eq!(extended, t0 + 35_000);

            // Advance 10s (total 25s > original 20s, < renewed 35s) -> lock still valid, defer it.
            clock_for_test.advance(parse_duration("PT10S").expect("10s"));
            store
                .defer(queue.clone(), SubQueue::Main, tok)
                .await
                .expect("defer");

            // Normal receive skips deferred message.
            let empty = store
                .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 10)
                .await
                .expect("receive empty");
            assert!(empty.is_empty());

            // Receive deferred by sequence number in PeekLock, then complete.
            let def = store
                .receive_by_sequence_number(
                    queue.clone(),
                    SubQueue::Main,
                    vec![SequenceNumber(1)],
                    ReceiveMode::PeekLock,
                )
                .await
                .expect("receive deferred");
            assert_eq!(def.len(), 1);
            assert_eq!(def[0].body, b"immediate");
            store
                .complete(
                    queue.clone(),
                    SubQueue::Main,
                    def[0].lock_token.expect("def token"),
                )
                .await
                .expect("complete deferred");

            // Advance 35s (total 60s) -> scheduled message seq 2 activates!
            clock_for_test.advance(parse_duration("PT35S").expect("35s"));
            let due = store
                .receive(
                    queue.clone(),
                    SubQueue::Main,
                    ReceiveMode::ReceiveAndDelete,
                    10,
                )
                .await
                .expect("receive due scheduled");
            assert_eq!(due.len(), 1);
            assert_eq!(due[0].sequence_number, SequenceNumber(2));
            assert_eq!(due[0].body, b"keep");
        },
    )
    .expect("arty block_on");
}

#[test]
fn persistent_disk_store_survives_reopen() {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("azbus-persist-{unique}"));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let layout = DiskLayout {
        directory: dir.clone(),
        database: "azbus.db".to_owned(),
        lock: "azbus.lock".to_owned(),
    };
    let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
        parse_instant("2026-06-01T00:00:00Z").expect("instant"),
    ));

    let l1 = layout.clone();
    let c1 = Arc::clone(&clock);
    block_on_with(&BootOptions::new("azbus-disk-1"), move |_| async move {
        let store = BrokerStore::open(Location::Disk(l1), c1, exec::spawner())
            .await
            .expect("open disk 1");
        let q = EntityName::parse("durable").expect("q");
        store
            .ensure_queue(QueueConfig::new(q.clone()))
            .await
            .expect("ensure");
        store
            .enqueue(
                q,
                vec![NewMessage {
                    message_id: Some("persisted-1".to_owned()),
                    body: b"survives-restart".to_vec(),
                    ..NewMessage::default()
                }],
            )
            .await
            .expect("enqueue");
    })
    .expect("run 1");

    let l2 = layout;
    let c2 = Arc::clone(&clock);
    block_on_with(&BootOptions::new("azbus-disk-2"), move |_| async move {
        let store = BrokerStore::open(Location::Disk(l2), c2, exec::spawner())
            .await
            .expect("open disk 2");
        let q = EntityName::parse("durable").expect("q");
        let msgs = store
            .receive(q, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 10)
            .await
            .expect("receive after reopen");
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].message_id.as_deref(), Some("persisted-1"));
        assert_eq!(msgs[0].body, b"survives-restart");
    })
    .expect("run 2");

    let _ = std::fs::remove_dir_all(&dir);
}
