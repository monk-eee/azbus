//! Integration tests for the read-only loopback admin peek endpoint (`GET /admin/peek/{*entity}`).

use azbus::auth::AuthOptions;
use azbus::wire::{
    EntityName, NewMessage, ReceiveMode, RuleConfig, SubQueue, SubscriptionConfig, TopicConfig,
    subscription_storage_path,
};
use azbus::{ServerOptions, start_server};
use azuniverse_clock::TestClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

async fn admin_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
) -> (u16, BTreeMap<String, String>, String) {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect admin listener");
    let req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write req");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read resp");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let mut lines = head.lines();
    let status = lines
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse::<u16>()
        .expect("u16 status");
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    (status, headers, body.to_owned())
}

fn test_options(initial_queues: Vec<EntityName>) -> ServerOptions {
    ServerOptions {
        runtime: RuntimeConfig {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            admin_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            location: None,
            seed: None,
            test_clock: TestClockSetting::Off,
            fault_injection: false,
            fault_seed: None,
            seismograph_monitor: false,
            log: LogSettings {
                level: azuniverse_runtime::LevelFilter::WARN,
                format: LogFormat::Text,
                file: None,
            },
        },
        amqp_port: 0,
        http_port: 0,
        initial_queues,
        record_dir: None,
        record_sdk: None,
        tls: None,
        auth: AuthOptions::default(),
        http_access: azbus::http_guard::HttpAccess::default(),
        admin_access: azuniverse_runtime::AdminAccess::new(),
        import_ms_config: None,
        events_endpoint: None,
        host_admin_url: None,
        shutdown_on_stdin_eof: false,
        max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
    }
}

#[test]
fn admin_peek_queue_is_non_destructive_and_handles_binary_and_truncation() {
    let boot = BootOptions::new("azbus-admin-peek-queue");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_000),
        ));
        let queue = EntityName::parse("orders").expect("queue name");
        let server = start_server(&test_options(vec![queue.clone()]), clock)
            .await
            .expect("start server");
        let store = &server.broker.store;

        let msg1 = NewMessage {
            message_id: Some("m-1".to_owned()),
            correlation_id: Some("corr-1".to_owned()),
            subject: Some("order.created".to_owned()),
            session_id: Some("sess-1".to_owned()),
            content_type: Some("application/json".to_owned()),
            body: br#"{"id":1}"#.to_vec(),
            ..NewMessage::default()
        };
        let msg2 = NewMessage {
            message_id: Some("m-2".to_owned()),
            body: vec![0xff, 0xfe, 0x00, 0x01],
            ..NewMessage::default()
        };
        // Multi-byte UTF-8 body > 64 KiB straddling the 64 KiB byte boundary.
        let mut huge_utf8 = "a".repeat(65_534);
        huge_utf8.push_str("🚀🎉");
        huge_utf8.push_str(&"b".repeat(1_024));
        let huge_bytes = huge_utf8.len();
        assert!(huge_bytes > 65_536);
        let msg3 = NewMessage {
            message_id: Some("m-3".to_owned()),
            body: huge_utf8.into_bytes(),
            ..NewMessage::default()
        };

        store
            .enqueue(queue.clone(), vec![msg1, msg2, msg3])
            .await
            .expect("enqueue");

        // Peek twice to verify strictly non-destructive behavior.
        for _ in 0..2 {
            let (status, headers, body) =
                admin_http(server.admin_addr, "GET", "/admin/peek/orders").await;
            assert_eq!(status, 200, "body={body}");
            assert_eq!(
                headers.get("content-type").map(String::as_str),
                Some("application/json")
            );
            let json: JsonValue = serde_json::from_str(&body).expect("json");
            assert_eq!(json["entity"], "orders");
            assert_eq!(json["subqueue"], "active");
            let msgs = json["messages"].as_array().expect("messages array");
            assert_eq!(msgs.len(), 3);

            assert_eq!(msgs[0]["sequence_number"], 1);
            assert_eq!(msgs[0]["message_id"], "m-1");
            assert_eq!(msgs[0]["enqueued_time_utc"], "2023-11-14T22:13:20.000Z");
            assert_eq!(msgs[0]["delivery_count"], 0);
            assert_eq!(msgs[0]["correlation_id"], "corr-1");
            assert_eq!(msgs[0]["subject"], "order.created");
            assert_eq!(msgs[0]["session_id"], "sess-1");
            assert_eq!(msgs[0]["content_type"], "application/json");
            assert!(msgs[0]["dead_letter_reason"].is_null());
            assert!(msgs[0]["dead_letter_error_description"].is_null());
            assert_eq!(msgs[0]["body_utf8"], r#"{"id":1}"#);
            assert_eq!(msgs[0]["body_base64"], STANDARD.encode(br#"{"id":1}"#));
            assert_eq!(msgs[0]["body_bytes"], 8);
            assert_eq!(msgs[0]["body_truncated"], false);

            // Non-UTF-8 message has null body_utf8 and valid base64.
            assert_eq!(msgs[1]["sequence_number"], 2);
            assert!(msgs[1]["body_utf8"].is_null());
            assert_eq!(
                msgs[1]["body_base64"],
                STANDARD.encode([0xff, 0xfe, 0x00, 0x01])
            );
            assert_eq!(msgs[1]["body_bytes"], 4);
            assert_eq!(msgs[1]["body_truncated"], false);

            // Oversized message is cleanly truncated at 64 KiB and UTF-8 char boundary.
            assert_eq!(msgs[2]["sequence_number"], 3);
            assert_eq!(msgs[2]["body_bytes"], huge_bytes);
            assert_eq!(msgs[2]["body_truncated"], true);
            let utf8_trunc = msgs[2]["body_utf8"].as_str().expect("truncated utf8");
            assert_eq!(utf8_trunc.len(), 65_534);
            let decoded_b64 = STANDARD
                .decode(msgs[2]["body_base64"].as_str().expect("b64"))
                .expect("valid base64");
            assert_eq!(decoded_b64.len(), 65_536);
        }

        // Pagination via count + from_seq.
        let (st_page, _, body_page) = admin_http(
            server.admin_addr,
            "GET",
            "/admin/peek/orders?count=1&from_seq=2",
        )
        .await;
        assert_eq!(st_page, 200, "body={body_page}");
        let page_json: JsonValue = serde_json::from_str(&body_page).expect("json");
        let page_msgs = page_json["messages"].as_array().expect("array");
        assert_eq!(page_msgs.len(), 1);
        assert_eq!(page_msgs[0]["sequence_number"], 2);

        // Confirm messages remain unlocked and unconsumed with delivery_count incremented only on actual receive.
        let received = store
            .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 1)
            .await
            .expect("receive");
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].sequence_number.0, 1);
        assert_eq!(received[0].delivery_count, 1);

        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn admin_peek_dead_letter_and_topic_subscriptions_and_errors() {
    let boot = BootOptions::new("azbus-admin-peek-dlq-sub");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_000),
        ));
        let queue = EntityName::parse("orders").expect("queue");
        let server = start_server(&test_options(vec![queue.clone()]), clock)
            .await
            .expect("start server");
        let store = &server.broker.store;

        // Enqueue, receive, and dead-letter a message on `orders`.
        store
            .enqueue(
                queue.clone(),
                vec![NewMessage {
                    message_id: Some("bad-1".to_owned()),
                    body: b"poison".to_vec(),
                    ..NewMessage::default()
                }],
            )
            .await
            .expect("enqueue");
        let locked = store
            .receive(queue.clone(), SubQueue::Main, ReceiveMode::PeekLock, 1)
            .await
            .expect("receive");
        let token = locked[0].lock_token.expect("lock token");
        store
            .dead_letter(
                queue.clone(),
                SubQueue::Main,
                token,
                "ValidationFailed".to_owned(),
                "missing order id".to_owned(),
            )
            .await
            .expect("dead_letter");

        // Dead-letter peek via both `?subqueue=deadletter` and `?subqueue=dlq`.
        for param in ["deadletter", "dlq"] {
            let (status, _, body) = admin_http(
                server.admin_addr,
                "GET",
                &format!("/admin/peek/orders?subqueue={param}"),
            )
            .await;
            assert_eq!(status, 200, "param={param} body={body}");
            let json: JsonValue = serde_json::from_str(&body).expect("json");
            assert_eq!(json["entity"], "orders");
            assert_eq!(json["subqueue"], "deadletter");
            let msgs = json["messages"].as_array().expect("messages");
            assert_eq!(msgs.len(), 1);
            assert_eq!(msgs[0]["message_id"], "bad-1");
            assert_eq!(msgs[0]["dead_letter_reason"], "ValidationFailed");
            assert_eq!(msgs[0]["dead_letter_error_description"], "missing order id");
            assert_eq!(msgs[0]["body_utf8"], "poison");
        }

        // Transfer DLQ returns 200 with empty list.
        let (st_tdlq, _, body_tdlq) = admin_http(
            server.admin_addr,
            "GET",
            "/admin/peek/orders?subqueue=transfer_dlq",
        )
        .await;
        assert_eq!(st_tdlq, 200, "body={body_tdlq}");
        let tdlq_json: JsonValue = serde_json::from_str(&body_tdlq).expect("json");
        assert_eq!(tdlq_json["subqueue"], "transfer_dlq");
        assert_eq!(tdlq_json["messages"].as_array().expect("array").len(), 0);

        // Topic + subscription peek (`events/Subscriptions/sub1`).
        let topic = EntityName::parse("events").expect("topic");
        let sub = EntityName::parse("sub1").expect("sub");
        store
            .create_topic(TopicConfig::new(topic.clone()))
            .await
            .expect("create topic");
        store
            .create_subscription(
                SubscriptionConfig::new(topic.clone(), sub.clone()),
                Some(RuleConfig::default_rule()),
            )
            .await
            .expect("create subscription");
        store
            .publish_to_topic(
                topic.clone(),
                vec![NewMessage {
                    message_id: Some("evt-1".to_owned()),
                    subject: Some("user.signed_up".to_owned()),
                    body: b"hello sub".to_vec(),
                    ..NewMessage::default()
                }],
            )
            .await
            .expect("publish");

        let (st_sub, _, body_sub) = admin_http(
            server.admin_addr,
            "GET",
            "/admin/peek/events/Subscriptions/sub1",
        )
        .await;
        assert_eq!(st_sub, 200, "body={body_sub}");
        let sub_json: JsonValue = serde_json::from_str(&body_sub).expect("json");
        assert_eq!(sub_json["entity"], "events/subscriptions/sub1");
        assert_eq!(sub_json["subqueue"], "active");
        let sub_msgs = sub_json["messages"].as_array().expect("sub messages");
        assert_eq!(sub_msgs.len(), 1);
        assert_eq!(sub_msgs[0]["message_id"], "evt-1");
        assert_eq!(sub_msgs[0]["subject"], "user.signed_up");
        assert_eq!(sub_msgs[0]["delivery_count"], 0);
        assert_eq!(sub_msgs[0]["body_utf8"], "hello sub");

        // Subscription message is still unlocked & receivable with delivery_count == 1.
        let sub_path = subscription_storage_path(&topic, &sub);
        let sub_recv = store
            .receive(sub_path, SubQueue::Main, ReceiveMode::PeekLock, 1)
            .await
            .expect("receive sub");
        assert_eq!(sub_recv.len(), 1);
        assert_eq!(sub_recv[0].delivery_count, 1);

        // Error cases: 404 for unknown queue / unknown subscription / bare topic.
        for missing in [
            "/admin/peek/unknown-queue",
            "/admin/peek/events/Subscriptions/missing",
            "/admin/peek/events",
        ] {
            let (st, _, body) = admin_http(server.admin_addr, "GET", missing).await;
            assert_eq!(st, 404, "path={missing} body={body}");
            let err_json: JsonValue = serde_json::from_str(&body).expect("error json");
            assert!(err_json["error"].as_str().is_some());
        }

        // Error cases: 400 for invalid subqueue, invalid entity, invalid count, invalid from_seq.
        for bad in [
            "/admin/peek/orders?subqueue=bogus",
            "/admin/peek/bad%20entity",
            "/admin/peek/orders?count=abc",
            "/admin/peek/orders?from_seq=nope",
        ] {
            let (st, _, body) = admin_http(server.admin_addr, "GET", bad).await;
            assert_eq!(st, 400, "path={bad} body={body}");
            let err_json: JsonValue = serde_json::from_str(&body).expect("error json");
            assert!(err_json["error"].as_str().is_some());
        }

        // Read-only enforcement: POST returns 405 Method Not Allowed.
        let (st_post, _, _) = admin_http(server.admin_addr, "POST", "/admin/peek/orders").await;
        assert_eq!(st_post, 405);

        server.stop().await;
    })
    .expect("arty boot");
}
