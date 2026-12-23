//! Integration tests for `azbus conformance export` and opt-in Event Grid delivery (`azuniverse-events`).

use azbus::auth::AuthOptions;
use azbus::conformance::{ConformanceManifest, ConformanceState, export_json, export_markdown};
use azbus::wire::EntityName;
use azbus::{ServerOptions, start_server};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting, exec};
use serde_json::Value as JsonValue;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

#[test]
fn conformance_export_produces_valid_honest_json_and_markdown() {
    let json_text = export_json().expect("export json");
    let manifest: ConformanceManifest = serde_json::from_str(&json_text).expect("parse json");
    assert_eq!(manifest.product, "azbus");
    assert!(manifest.operations.len() >= 15);
    assert!(
        manifest
            .operations
            .iter()
            .filter(|entry| entry.state == ConformanceState::Exact)
            .all(|entry| entry
                .evidence
                .iter()
                .any(|e| e == "tests/differential/evidence/differential-report.json")),
        "every exact operation must cite archived live Azure differential evidence"
    );

    let md = export_markdown().expect("export markdown");
    assert!(md.contains("atompub-admin"));
    assert!(md.contains("amqp-transactions"));
}

#[test]
fn events_endpoint_receives_service_bus_event_grid_notifications() {
    let boot = BootOptions::new("azbus-events-test");
    block_on_with(&boot, |_| async {
        // 1. Start a local loopback HTTP webhook collector to capture Event Grid POSTs.
        let webhook_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind webhook");
        let webhook_addr = webhook_listener.local_addr().expect("webhook addr");
        let (tx, mut rx) = mpsc::channel::<String>(8);

        let webhook_task = exec::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = webhook_listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 16_384];
                let mut filled = 0usize;
                loop {
                    let n = sock.read(&mut buf[filled..]).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    filled += n;
                    let text = String::from_utf8_lossy(&buf[..filled]);
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let content_len = head
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        if body.len() >= content_len {
                            let _ = tx.send(body[..content_len].to_owned()).await;
                            let _ = sock
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                            break;
                        }
                    }
                }
            }
        });

        // 2. Start Azbus with `--events-endpoint` pointing at the loopback collector.
        let opts = ServerOptions {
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
            initial_queues: vec![EntityName::parse("evt-q").expect("q")],
            record_dir: None,
            record_sdk: None,
            tls: None,
            auth: AuthOptions::default(),
            http_access: azbus::http_guard::HttpAccess::default(),
            admin_access: azuniverse_runtime::AdminAccess::new(),
            import_ms_config: None,
            events_endpoint: Some(format!("http://{webhook_addr}/events")),
            host_admin_url: None,
            shutdown_on_stdin_eof: false,
            max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
        };
        let server = start_server(&opts, Arc::new(SystemClock))
            .await
            .expect("start server");

        // 3. Send a message over HTTP -> triggers `ActiveMessagesAvailableWithNoListeners`.
        let mut http = TcpStream::connect(server.http_addr)
            .await
            .expect("connect HTTP");
        let req = format!(
            "POST /evt-q/messages HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: 5\r\n\r\nhello",
            server.http_addr
        );
        http.write_all(req.as_bytes()).await.expect("write POST");
        let mut resp = String::new();
        http.read_to_string(&mut resp).await.expect("read POST");
        assert!(resp.starts_with("HTTP/1.1 201"));

        let body1 = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("active event timeout")
            .expect("active event payload");
        let evts1: JsonValue = serde_json::from_str(&body1).expect("parse Event Grid array");
        assert_eq!(
            evts1[0]["eventType"].as_str(),
            Some("Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners")
        );
        assert_eq!(evts1[0]["subject"].as_str(), Some("evt-q"));
        assert_eq!(evts1[0]["data"]["queueName"].as_str(), Some("evt-q"));

        // 4. Trigger dead-letter notification directly via BrokerState hook.
        server
            .broker
            .notify_dead_lettered(&EntityName::parse("evt-q").expect("q"));
        let body2 = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("dlq event timeout")
            .expect("dlq event payload");
        let evts2: JsonValue = serde_json::from_str(&body2).expect("parse Event Grid array");
        assert_eq!(
            evts2[0]["eventType"].as_str(),
            Some("Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners")
        );

        let _ = webhook_task.await;
        server.stop().await;
    })
    .expect("arty boot");
}
