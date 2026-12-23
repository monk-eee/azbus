//! Integration tests for `MaxSizeInMegabytes` (`QuotaExceeded`) and clock-driven `AutoDeleteOnIdle`.

use azbus::auth::AuthOptions;
use azbus::wire::{EntityName, NewMessage, QueueConfig, ReceiveMode, ServiceBusError, SubQueue};
use azbus::{ServerOptions, start_server};
use azuniverse_clock::TestClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

async fn http_status_and_body(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect HTTP");
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.expect("write head");
    stream.write_all(body).await.expect("write body");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read HTTP");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (h, b) = text.split_once("\r\n\r\n").expect("HTTP response");
    let status = h
        .lines()
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("code")
        .parse::<u16>()
        .expect("u16");
    (status, b.to_owned())
}

fn opts() -> ServerOptions {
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
fn max_size_in_megabytes_enforces_quota_exceeded_and_recovers_after_drain() {
    let boot = BootOptions::new("azbus-quota-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let server = start_server(&opts(), clock).await.expect("start server");

        // Create a 1 MiB queue via AtomPub XML.
        let xml =
            r#"<QueueDescription><MaxSizeInMegabytes>1</MaxSizeInMegabytes></QueueDescription>"#;
        let (st, resp) =
            http_status_and_body(server.http_addr, "PUT", "/tiny-q", xml.as_bytes()).await;
        assert_eq!(st, 201, "body={resp}");
        assert!(resp.contains("<MaxSizeInMegabytes>1</MaxSizeInMegabytes>"));

        // 600 KiB fits inside 1 MiB (1,048,576 bytes).
        let chunk = vec![b'x'; 600 * 1024];
        let (s1, _) =
            http_status_and_body(server.http_addr, "POST", "/tiny-q/messages", &chunk).await;
        assert_eq!(s1, 201);

        // Second 600 KiB exceeds 1 MiB -> HTTP 403 Forbidden + store returns QuotaExceeded (`com.microsoft:quota-exceeded`).
        let (s2, b2) =
            http_status_and_body(server.http_addr, "POST", "/tiny-q/messages", &chunk).await;
        assert_eq!(s2, 403, "expected 403 QuotaExceeded, got {s2}: {b2}");

        let q = EntityName::parse("tiny-q").expect("q");
        let err = server
            .broker
            .store
            .enqueue(
                q.clone(),
                vec![NewMessage {
                    body: chunk.clone(),
                    ..NewMessage::default()
                }],
            )
            .await
            .expect_err("expected QuotaExceeded");
        assert!(matches!(err, ServiceBusError::QuotaExceeded(_)));
        assert_eq!(err.amqp_condition(), "com.microsoft:quota-exceeded");

        // Draining the first message frees the quota so the next 600 KiB succeeds.
        let drained = server
            .broker
            .store
            .receive(q.clone(), SubQueue::Main, ReceiveMode::ReceiveAndDelete, 1)
            .await
            .expect("drain");
        assert_eq!(drained.len(), 1);
        server
            .broker
            .store
            .enqueue(
                q,
                vec![NewMessage {
                    body: chunk,
                    ..NewMessage::default()
                }],
            )
            .await
            .expect("enqueue after drain");

        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn auto_delete_on_idle_respects_activity_and_sweeps_deterministically_with_test_clock() {
    let boot = BootOptions::new("azbus-idle-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let server = start_server(&opts(), clock.clone())
            .await
            .expect("start server");

        // Create queue with 5-minute AutoDeleteOnIdle via AtomPub XML.
        let xml =
            r#"<QueueDescription><AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle></QueueDescription>"#;
        let (st, resp) =
            http_status_and_body(server.http_addr, "PUT", "/idle-q", xml.as_bytes()).await;
        assert_eq!(st, 201, "body={resp}");
        assert!(resp.contains("<AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle>"));

        // Also create a permanent queue (no AutoDeleteOnIdle) to verify it is untouched.
        server
            .broker
            .store
            .ensure_queue(QueueConfig::new(EntityName::parse("keep-q").expect("q")))
            .await
            .expect("keep-q");

        // At +4m59s: still alive.
        clock.advance(Duration::from_secs(299));
        let (st_before, _) = http_status_and_body(server.http_addr, "GET", "/idle-q", b"").await;
        assert_eq!(st_before, 200);
        assert_eq!(
            server
                .broker
                .store
                .sweep_idle_entities()
                .await
                .expect("sweep"),
            0
        );

        // Sending a message at +4m59s refreshes `accessed_at_ms`.
        let (st_send, _) =
            http_status_and_body(server.http_addr, "POST", "/idle-q/messages", b"bump").await;
        assert_eq!(st_send, 201);

        // At +7m (2m01s since last activity): still alive!
        clock.advance(Duration::from_secs(121));
        let (st_mid, _) = http_status_and_body(server.http_addr, "GET", "/idle-q", b"").await;
        assert_eq!(st_mid, 200);

        // At +10m (5m01s since last activity): GET returns 404 immediately, and sweep physically deletes it.
        clock.advance(Duration::from_secs(180));
        let (st_gone, _) = http_status_and_body(server.http_addr, "GET", "/idle-q", b"").await;
        assert_eq!(st_gone, 404);

        let deleted = server
            .broker
            .store
            .sweep_idle_entities()
            .await
            .expect("sweep");
        assert_eq!(deleted, 1);
        assert!(
            !server
                .broker
                .store
                .queue_exists(EntityName::parse("idle-q").expect("q"))
                .await
                .expect("exists")
        );
        assert!(
            server
                .broker
                .store
                .queue_exists(EntityName::parse("keep-q").expect("q"))
                .await
                .expect("keep exists")
        );

        server.stop().await;
    })
    .expect("arty boot");
}
