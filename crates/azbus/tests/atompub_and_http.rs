//! End-to-end AtomPub Administration REST and HTTP Data Plane REST integration tests on `arty`.

#![allow(clippy::expect_used)] // Test assertions may panic on unexpected fixture failure.

use azbus::{ServerOptions, start_server};
use azuniverse_clock::TestClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

struct HttpResp {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

async fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &str,
) -> HttpResp {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect to HTTP listener");
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes()).await.expect("write HTTP");

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read HTTP");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let mut lines = head.lines();
    let status_line = lines.next().expect("status line");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse::<u16>()
        .expect("numeric status");
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    HttpResp {
        status,
        headers,
        body: resp_body.to_owned(),
    }
}

fn test_server_options() -> ServerOptions {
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
        initial_queues: vec![],
        record_dir: None,
        record_sdk: None,
        tls: None,
        auth: azbus::auth::AuthOptions::default(),
        import_ms_config: None,
        events_endpoint: None,
    }
}

#[test]
fn atompub_admin_crud_and_http_data_plane_roundtrip_on_arty() {
    let boot = BootOptions::new("azbus-http-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_000),
        ));
        let server = start_server(&test_server_options(), clock.clone())
            .await
            .expect("start server");
        let addr = server.http_addr;

        // 1. Namespace info.
        let ns = http_call(addr, "GET", "/$namespaceinfo?api-version=2021-05", &[], "").await;
        assert_eq!(ns.status, 200);
        assert!(ns.body.contains("<MessagingSKU>Standard</MessagingSKU>"));
        assert!(ns.body.contains("<NamespaceType>Messaging</NamespaceType>"));

        // 2. Create queue via AtomPub PUT -> 201 Created; duplicate PUT -> 409 Conflict.
        let q_xml = r#"<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">
            <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
                <LockDuration>PT30S</LockDuration>
                <MaxDeliveryCount>7</MaxDeliveryCount>
                <RequiresDuplicateDetection>true</RequiresDuplicateDetection>
            </QueueDescription></content></entry>"#;
        let created = http_call(
            addr,
            "PUT",
            "/atom-q?api-version=2021-05",
            &[("Content-Type", "application/atom+xml;type=entry")],
            q_xml,
        )
        .await;
        assert_eq!(created.status, 201, "body={}", created.body);
        assert!(created.body.contains("<LockDuration>PT30S</LockDuration>"));
        assert!(created.body.contains("<MaxDeliveryCount>7</MaxDeliveryCount>"));

        let conflict = http_call(addr, "PUT", "/atom-q", &[], q_xml).await;
        assert_eq!(conflict.status, 409);

        // Update queue with If-Match: * -> 200 OK.
        let q_upd = q_xml.replace("<MaxDeliveryCount>7</MaxDeliveryCount>", "<MaxDeliveryCount>12</MaxDeliveryCount>");
        let updated = http_call(addr, "PUT", "/atom-q", &[("If-Match", "*")], &q_upd).await;
        assert_eq!(updated.status, 200);
        assert!(updated.body.contains("<MaxDeliveryCount>12</MaxDeliveryCount>"));

        // Create second queue and test $Resources/Queues paging ($skip/$top).
        let q2 = http_call(addr, "PUT", "/zeta-q", &[], "<QueueDescription/>").await;
        assert_eq!(q2.status, 201);
        let feed = http_call(addr, "GET", "/$Resources/Queues?$skip=0&$top=1", &[], "").await;
        assert_eq!(feed.status, 200);
        assert!(feed.body.contains("<title type=\"text\">atom-q</title>"));
        assert!(!feed.body.contains("<title type=\"text\">zeta-q</title>"));

        // 3. HTTP Data Plane REST on `atom-q`: empty -> send -> peek-lock -> renew -> unlock -> complete -> receive-and-delete.
        let empty = http_call(addr, "POST", "/atom-q/messages/head", &[], "").await;
        assert_eq!(empty.status, 204);

        let sent = http_call(
            addr,
            "POST",
            "/atom-q/messages",
            &[
                ("Content-Type", "text/plain"),
                ("BrokerProperties", r#"{"MessageId":"http-1","Label":"order"}"#),
                ("x-tier", "gold"),
            ],
            "hello-http",
        )
        .await;
        assert_eq!(sent.status, 201);

        // Live runtime count via AtomPub GET shows ActiveMessageCount = 1.
        let q_get = http_call(addr, "GET", "/atom-q", &[], "").await;
        assert_eq!(q_get.status, 200);
        assert!(q_get.body.contains("<d2p1:ActiveMessageCount>1</d2p1:ActiveMessageCount>"));

        // PeekLock receive.
        let peeked = http_call(addr, "POST", "/atom-q/messages/head", &[], "").await;
        assert_eq!(peeked.status, 201);
        assert_eq!(peeked.body, "hello-http");
        assert_eq!(
            peeked.headers.get("x-tier").map(String::as_str),
            Some("\"gold\"")
        );
        let bp: JsonValue = serde_json::from_str(
            peeked.headers.get("brokerproperties").expect("BrokerProperties"),
        )
        .expect("parse BrokerProperties");
        let seq = bp["SequenceNumber"].as_i64().expect("SequenceNumber");
        let lock = bp["LockToken"].as_str().expect("LockToken");
        assert_eq!(bp["DeliveryCount"].as_u64(), Some(1));
        assert_eq!(bp["MessageId"].as_str(), Some("http-1"));
        assert!(peeked.headers.contains_key("location"));

        // Renew lock via POST /messages/{seq}/{lock}.
        clock.advance(Duration::from_secs(10));
        let renewed = http_call(
            addr,
            "POST",
            &format!("/atom-q/messages/{seq}/{lock}"),
            &[],
            "",
        )
        .await;
        assert_eq!(renewed.status, 200);
        assert!(renewed.headers.contains_key("brokerproperties"));

        // Unlock (abandon) via PUT /messages/{seq}/{lock}.
        let unlocked = http_call(
            addr,
            "PUT",
            &format!("/atom-q/messages/{seq}/{lock}"),
            &[],
            "",
        )
        .await;
        assert_eq!(unlocked.status, 200);

        // Re-receive -> DeliveryCount = 2, then Complete via DELETE /messages/{seq}/{lock}.
        let peeked2 = http_call(addr, "POST", "/atom-q/messages/head", &[], "").await;
        assert_eq!(peeked2.status, 201);
        let bp2: JsonValue = serde_json::from_str(
            peeked2.headers.get("brokerproperties").expect("BrokerProperties"),
        )
        .expect("parse BrokerProperties");
        assert_eq!(bp2["DeliveryCount"].as_u64(), Some(2));
        let lock2 = bp2["LockToken"].as_str().expect("LockToken");

        let completed = http_call(
            addr,
            "DELETE",
            &format!("/atom-q/messages/{seq}/{lock2}"),
            &[],
            "",
        )
        .await;
        assert_eq!(completed.status, 200);

        let q_after = http_call(addr, "GET", "/atom-q", &[], "").await;
        assert!(q_after.body.contains("<d2p1:ActiveMessageCount>0</d2p1:ActiveMessageCount>"));

        // ReceiveAndDelete via DELETE /messages/head.
        let sent2 = http_call(addr, "POST", "/atom-q/messages", &[], "fast-delete").await;
        assert_eq!(sent2.status, 201);
        let rad = http_call(addr, "DELETE", "/atom-q/messages/head", &[], "").await;
        assert_eq!(rad.status, 200);
        assert_eq!(rad.body, "fast-delete");
        let rad_empty = http_call(addr, "DELETE", "/atom-q/messages/head", &[], "").await;
        assert_eq!(rad_empty.status, 204);

        // 4. AtomPub Topic + Subscription + SQL-92 Rule CRUD + HTTP topic fan-out.
        let t_create = http_call(
            addr,
            "PUT",
            "/events-t",
            &[],
            "<TopicDescription><DefaultMessageTimeToLive>P7D</DefaultMessageTimeToLive></TopicDescription>",
        )
        .await;
        assert_eq!(t_create.status, 201);

        let sub_create = http_call(
            addr,
            "PUT",
            "/events-t/subscriptions/vip",
            &[],
            "<SubscriptionDescription><MaxDeliveryCount>5</MaxDeliveryCount></SubscriptionDescription>",
        )
        .await;
        assert_eq!(sub_create.status, 201);

        // Replace $Default with a SQL-92 rule + action.
        let del_default = http_call(
            addr,
            "DELETE",
            "/events-t/subscriptions/vip/rules/$Default",
            &[],
            "",
        )
        .await;
        assert_eq!(del_default.status, 200);

        let rule_xml = r#"<RuleDescription xmlns:i="http://www.w3.org/2001/XMLSchema-instance">
            <Filter i:type="SqlFilter"><SqlExpression>region = 'apac'</SqlExpression></Filter>
            <Action i:type="SqlRuleAction"><SqlExpression>SET routed = 'yes'</SqlExpression></Action>
        </RuleDescription>"#;
        let rule_create = http_call(
            addr,
            "PUT",
            "/events-t/subscriptions/vip/rules/apac-only",
            &[],
            rule_xml,
        )
        .await;
        assert_eq!(rule_create.status, 201, "body={}", rule_create.body);

        let rules_feed = http_call(
            addr,
            "GET",
            "/events-t/Subscriptions/vip/Rules",
            &[],
            "",
        )
        .await;
        assert_eq!(rules_feed.status, 200);
        assert!(rules_feed.body.contains("apac-only"));

        // Publish non-matching + matching message to topic over HTTP.
        assert_eq!(
            http_call(addr, "POST", "/events-t/messages", &[("region", "emea")], "skip").await.status,
            201
        );
        assert_eq!(
            http_call(addr, "POST", "/events-t/messages", &[("region", "apac")], "keep").await.status,
            201
        );

        let sub_msg = http_call(
            addr,
            "DELETE",
            "/events-t/subscriptions/vip/messages/head",
            &[],
            "",
        )
        .await;
        assert_eq!(sub_msg.status, 200);
        assert_eq!(sub_msg.body, "keep");
        assert_eq!(
            sub_msg.headers.get("routed").map(String::as_str),
            Some("\"yes\"")
        );

        // Cascade delete topic + delete queue -> 404 on subsequent GET.
        assert_eq!(http_call(addr, "DELETE", "/events-t", &[], "").await.status, 200);
        assert_eq!(
            http_call(addr, "GET", "/events-t/subscriptions/vip", &[], "").await.status,
            404
        );
        assert_eq!(http_call(addr, "DELETE", "/atom-q", &[], "").await.status, 200);
        assert_eq!(http_call(addr, "GET", "/atom-q", &[], "").await.status, 404);

        server.stop().await;
    })
    .expect("arty boot");
}
