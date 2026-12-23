use azbus::seed::apply_seed_str;
use azbus::store::BrokerStore;
use azbus::wire::{EntityName, NewMessage, QueueConfig, ReceiveMode, ServiceBusError, SubQueue};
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

#[test]
fn same_connection_contending_session_link_rejected_with_session_cannot_be_locked() {
    use azbus::amqp_conn::{BrokerState, serve_connection};
    use azbus_amqp::{
        Attach, Begin, Detach, Frame, Open, PROTOCOL_AMQP, Performative, ProtocolHeader, Role,
        Terminus, Value,
    };
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

    async fn read_frame(stream: &mut DuplexStream) -> Frame {
        let mut header = [0u8; 8];
        stream.read_exact(&mut header).await.expect("frame header");
        let size = Frame::validate_header_size(header, 262_144).expect("frame size");
        let mut payload = vec![0u8; size - 8];
        stream.read_exact(&mut payload).await.expect("frame body");
        Frame::decode_parts(header, &payload, 262_144).expect("decode frame")
    }

    async fn write_frame(stream: &mut DuplexStream, frame: &Frame) {
        let bytes = frame.encode().expect("encode frame");
        stream.write_all(&bytes).await.expect("write frame");
        stream.flush().await.expect("flush frame");
    }

    let seed = r#"
[[queues]]
name = "session-orders"
requires_session = true
lock_duration = "PT1M"
"#;

    block_on_with(
        &BootOptions::new("azbus-session-link-contention"),
        move |_| async move {
            let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
                parse_instant("2026-07-01T00:00:00Z").expect("instant"),
            ));
            let store = BrokerStore::open(Location::Memory, clock, exec::spawner())
                .await
                .expect("open store");
            apply_seed_str(&store, seed).await.expect("apply seed");

            let broker = BrokerState::new(store, "azbus-test");
            let (mut client, server) = tokio::io::duplex(64 * 1024);
            let server_task = exec::spawn(async move {
                let _ = serve_connection(server, broker).await;
            });

            // AMQP 1.0 header + Open + Begin on ONE connection.
            client
                .write_all(&ProtocolHeader::Amqp.as_bytes())
                .await
                .expect("amqp header");
            let mut hdr = [0u8; 8];
            client.read_exact(&mut hdr).await.expect("server header");
            assert_eq!(hdr, PROTOCOL_AMQP);

            write_frame(
                &mut client,
                &Frame::amqp(
                    0,
                    Performative::Open(Open {
                        container_id: "test-client".to_owned(),
                        hostname: None,
                        max_frame_size: 65_536,
                        channel_max: 255,
                        idle_timeout_ms: None,
                    })
                    .encode(),
                ),
            )
            .await;
            let _ = read_frame(&mut client).await;

            let begin = Frame::amqp(
                0,
                Performative::Begin(Begin {
                    remote_channel: None,
                    next_outgoing_id: 0,
                    incoming_window: 100,
                    outgoing_window: 100,
                    handle_max: 64,
                })
                .encode(),
            );
            write_frame(&mut client, &begin).await;
            let _ = read_frame(&mut client).await;

            let attach_session = |name: &str, handle: u32| {
                Frame::amqp(
                    0,
                    Performative::Attach(Attach {
                        name: name.to_owned(),
                        handle,
                        role: Role::Receiver,
                        snd_settle_mode: None,
                        rcv_settle_mode: None,
                        source: Some(Terminus {
                            address: Some("session-orders".to_owned()),
                            filter: vec![(
                                Value::Symbol("com.microsoft:session-filter".to_owned()),
                                Value::String("sess-1".to_owned()),
                            )],
                            ..Terminus::default()
                        }),
                        target: Some(Terminus::default()),
                        initial_delivery_count: None,
                        max_message_size: None,
                        properties: Vec::new(),
                        is_coordinator: false,
                    })
                    .encode(),
                )
            };

            // Link 1 locks `sess-1` cleanly.
            write_frame(&mut client, &attach_session("rx-link-1", 0)).await;
            let reply1 = Performative::decode(&read_frame(&mut client).await.body).expect("p1");
            assert!(matches!(reply1, Performative::Attach(_)));

            // Link 2 on the SAME connection contending for `sess-1` must receive SessionCannotBeLocked.
            write_frame(&mut client, &attach_session("rx-link-2", 1)).await;
            let reply2a = Performative::decode(&read_frame(&mut client).await.body).expect("p2a");
            assert!(matches!(reply2a, Performative::Attach(_)));
            let reply2b = Performative::decode(&read_frame(&mut client).await.body).expect("p2b");
            match reply2b {
                Performative::Detach(Detach {
                    error: Some(err), ..
                }) => {
                    assert_eq!(err.condition, "com.microsoft:session-cannot-be-locked");
                }
                other => panic!("expected Detach(SessionCannotBeLocked), got {other:?}"),
            }

            // Detaching link 1 releases `sess-1`, so link 3 on the same connection can now lock it.
            write_frame(
                &mut client,
                &Frame::amqp(
                    0,
                    Performative::Detach(Detach {
                        handle: 0,
                        closed: true,
                        error: None,
                    })
                    .encode(),
                ),
            )
            .await;
            let _ = read_frame(&mut client).await;

            write_frame(&mut client, &attach_session("rx-link-3", 2)).await;
            let reply3 = Performative::decode(&read_frame(&mut client).await.body).expect("p3");
            assert!(matches!(reply3, Performative::Attach(_)));

            // Ending the AMQP session ends its links, and with link 3 its lock.
            let end = Frame::amqp(0, Performative::End { error: None }.encode());
            write_frame(&mut client, &end).await;
            let _ = read_frame(&mut client).await;
            write_frame(&mut client, &begin).await;
            let _ = read_frame(&mut client).await;
            write_frame(&mut client, &attach_session("rx-link-4", 0)).await;
            let _ = read_frame(&mut client).await;
            // A refused link would be detached now. This one gets an answer to its flow instead.
            let echo = Performative::Flow(azbus_amqp::Flow {
                next_incoming_id: Some(1),
                incoming_window: 100,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(0),
                available: None,
                drain: false,
                echo: true,
            });
            write_frame(&mut client, &Frame::amqp(0, echo.encode())).await;
            let reply4 = Performative::decode(&read_frame(&mut client).await.body).expect("p4");
            assert!(matches!(reply4, Performative::Flow(_)), "{reply4:?}");

            drop(client);
            let _ = server_task.await;
        },
    )
    .expect("arty block_on");
}

#[test]
fn a_restart_frees_sessions_that_were_locked() {
    block_on_with(&BootOptions::new("azbus-session-restart"), |_| async {
        let folder = tempfile::tempdir().expect("folder");
        let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
            parse_instant("2026-07-01T00:00:00Z").expect("instant"),
        ));
        let open = || {
            let location = Location::Disk(azuniverse_store::DiskLayout {
                directory: folder.path().to_owned(),
                database: "azbus.db".to_owned(),
                lock: "azbus.lock".to_owned(),
            });
            BrokerStore::open(location, Arc::clone(&clock), exec::spawner())
        };
        let queue = EntityName::parse("orders").expect("name");
        let session = || Some("s".to_owned());

        let store = open().await.expect("open");
        store
            .ensure_queue(QueueConfig {
                requires_session: true,
                ..QueueConfig::new(queue.clone())
            })
            .await
            .expect("queue");
        store
            .acquire_session_lock(queue.clone(), session(), "conn-7:one".to_owned())
            .await
            .expect("lock");
        store
            .acquire_session_lock(queue.clone(), session(), "conn-8:two".to_owned())
            .await
            .expect_err("locked by another link");
        let ids = ["1", "2", "3"];
        let messages = ids.map(|id| NewMessage {
            message_id: Some(id.to_owned()),
            session_id: session(),
            ..NewMessage::default()
        });
        store
            .enqueue(queue.clone(), messages.to_vec())
            .await
            .expect("send");
        let (main, lock) = (SubQueue::Main, ReceiveMode::PeekLock);
        let taken = store
            .receive_for_session(queue.clone(), main, "s".to_owned(), lock, 2)
            .await
            .expect("receive");
        assert_eq!(taken.len(), 2);
        drop(store);

        // No link survived, so nobody else can hold the session or its messages.
        let store = open().await.expect("open again");
        store
            .acquire_session_lock(queue.clone(), session(), "conn-8:two".to_owned())
            .await
            .expect("lock after the restart");
        let taken = store
            .receive_for_session(queue, main, "s".to_owned(), lock, 10)
            .await
            .expect("receive");
        let taken: Vec<_> = taken
            .iter()
            .map(|message| (message.message_id.as_deref(), message.delivery_count))
            .collect();
        assert_eq!(taken, ids.map(|id| (Some(id), 1)));
    })
    .expect("arty block_on");
}

/// The connection is dropped while the program stops, and its lock still has to be released.
#[test]
fn the_program_stops_normally_while_a_session_is_locked() {
    use crate::partial_frames::frame;
    use azbus_amqp::{Attach, Begin, Open, PROTOCOL_AMQP, Performative, Role, Terminus, Value};
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};

    let folder = tempfile::tempdir().expect("folder");
    let seed = folder.path().join("azbus.toml");
    std::fs::write(
        &seed,
        "[[queues]]\nname = \"orders\"\nrequires_session = true\n",
    )
    .expect("seed");
    let mut child = crate::http_guard::serve_command()
        .arg("--seed")
        .arg(&seed)
        .spawn()
        .expect("spawn azbus");
    let mut banner = String::new();
    BufReader::new(child.stdout.as_mut().expect("stdout"))
        .read_line(&mut banner)
        .expect("banner");
    let address = banner
        .split_once("AMQP 1.0: ")
        .and_then(|(_, rest)| rest.split(',').next())
        .expect("AMQP address in banner");
    let mut client = std::net::TcpStream::connect(address).expect("connect");
    client
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .expect("timeout");

    let mut request = PROTOCOL_AMQP.to_vec();
    for performative in [
        Performative::Open(Open {
            container_id: "client".to_owned(),
            hostname: None,
            max_frame_size: 65_536,
            channel_max: 8,
            idle_timeout_ms: None,
        }),
        Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 1,
            incoming_window: 100,
            outgoing_window: 100,
            handle_max: 8,
        }),
        Performative::Attach(Attach {
            name: "link".to_owned(),
            handle: 0,
            role: Role::Receiver,
            snd_settle_mode: None,
            rcv_settle_mode: None,
            source: Some(Terminus {
                filter: vec![(
                    Value::Symbol("com.microsoft:session-filter".to_owned()),
                    Value::String("s".to_owned()),
                )],
                ..Terminus::with_address("orders")
            }),
            target: Some(Terminus::with_address("client")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        }),
    ] {
        request.extend(frame(&performative));
    }
    client.write_all(&request).expect("write");
    client.read_exact(&mut [0; 8]).expect("header");
    for _ in 0..3 {
        let mut size = [0; 4];
        client.read_exact(&mut size).expect("frame");
        let size = usize::try_from(u32::from_be_bytes(size)).expect("size");
        client.read_exact(&mut vec![0; size - 4]).expect("frame");
    }

    drop(child.stdin.take());
    let output = child.wait_with_output().expect("exit");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{:?}: {error}", output.status);
    assert!(!error.contains("panicked"), "{error}");
}

#[test]
fn renewing_a_session_keeps_the_messages_of_its_receiver_locked() {
    block_on_with(&BootOptions::new("azbus-session-renew"), |_| async {
        let clock = TestClock::frozen(parse_instant("2026-07-01T00:00:00Z").expect("instant"));
        let store = BrokerStore::open(Location::Memory, Arc::new(clock.clone()), exec::spawner())
            .await
            .expect("open");
        let queue = EntityName::parse("orders").expect("name");
        let config = QueueConfig {
            requires_session: true,
            lock_duration_ms: 60_000,
            ..QueueConfig::new(queue.clone())
        };
        store.ensure_queue(config).await.expect("queue");
        let message = NewMessage {
            session_id: Some("s".to_owned()),
            ..NewMessage::default()
        };
        store
            .enqueue(queue.clone(), vec![message])
            .await
            .expect("send");
        store
            .acquire_session_lock(queue.clone(), Some("s".to_owned()), "one".to_owned())
            .await
            .expect("lock");
        let take = async || {
            let (main, lock) = (SubQueue::Main, ReceiveMode::PeekLock);
            store
                .receive_for_session(queue.clone(), main, "s".to_owned(), lock, 1)
                .await
                .expect("receive")
        };
        let taken = take().await;
        let forty_seconds = parse_duration("PT40S").expect("duration");
        for _ in 0..3 {
            clock.advance(forty_seconds);
            store
                .renew_session_lock(queue.clone(), "s".to_owned())
                .await
                .expect("renew");
        }
        assert_eq!(take().await, [], "delivered a second time");
        let token = taken[0].lock_token.expect("token");
        store
            .complete(queue.clone(), SubQueue::Main, token)
            .await
            .expect("still locked");
    })
    .expect("arty block_on");
}
