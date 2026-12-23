//! Integration tests for `azuniverse up --with azbus` host registration and `--shutdown-on-stdin-eof`.

use azbus::auth::AuthOptions;
use azbus::{ServerOptions, start_server};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting, exec};
use serde_json::Value as JsonValue;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[test]
fn registers_and_deregisters_with_supervising_azuniverse_host() {
    let boot = BootOptions::new("azbus-host-reg-test");
    block_on_with(&boot, |_| async {
        let host_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock azuniverse host");
        let host_addr = host_listener.local_addr().expect("host addr");
        let (tx, mut rx) = mpsc::channel::<(String, String, bool, String)>(4);

        let host_task = exec::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = host_listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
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
                            let req_line = head.lines().next().unwrap_or("");
                            let mut parts = req_line.split_whitespace();
                            let method = parts.next().unwrap_or("").to_owned();
                            let path = parts.next().unwrap_or("").to_owned();
                            let has_mutation_hdr = head
                                .lines()
                                .any(|l| l.to_ascii_lowercase().starts_with("x-azuniverse-ui:"));
                            let _ = tx
                                .send((method, path, has_mutation_hdr, body[..content_len].to_owned()))
                                .await;
                            let _ = sock
                                .write_all(
                                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                                )
                                .await;
                            break;
                        }
                    }
                }
            }
        });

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
            initial_queues: vec![],
            record_dir: None,
            record_sdk: None,
            tls: None,
            auth: AuthOptions::default(),
            http_access: azbus::http_guard::HttpAccess::default(),
            admin_access: azuniverse_runtime::AdminAccess::new(),
            import_ms_config: None,
            events_endpoint: None,
            host_admin_url: Some(format!("http://{host_addr}")),
            shutdown_on_stdin_eof: false,
            max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
        };
        let server = start_server(&opts, Arc::new(SystemClock))
            .await
            .expect("start server");

        // 1. Startup must have POSTed `/discovery/register` with `x-azuniverse-ui` header.
        let (method, path, has_hdr, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("register timeout")
            .expect("register request");
        assert_eq!(method, "POST");
        assert_eq!(path, "/discovery/register");
        assert!(has_hdr, "expected x-azuniverse-ui header on registration");
        let parsed: JsonValue = serde_json::from_str(&body).expect("register json");
        assert_eq!(parsed["name"].as_str(), Some("azbus"));
        assert_eq!(
            parsed["admin_url"].as_str(),
            Some(format!("http://{}", server.admin_addr).as_str())
        );
        assert_eq!(
            parsed["endpoints"][0]["port"].as_u64(),
            Some(u64::from(server.http_addr.port()))
        );
        assert_eq!(
            parsed["connection_strings"][0]["env"].as_str(),
            Some("SERVICEBUS_CONNECTION_STRING")
        );

        // 2. Graceful stop must DELETE `/discovery/register/azbus`.
        server.stop().await;
        let (d_method, d_path, d_hdr, _) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("deregister timeout")
            .expect("deregister request");
        assert_eq!(d_method, "DELETE");
        assert_eq!(d_path, "/discovery/register/azbus");
        assert!(d_hdr, "expected x-azuniverse-ui header on deregistration");

        let _ = host_task.await;
    })
    .expect("arty boot");
}

#[test]
fn real_binary_exits_cleanly_on_stdin_eof_for_azuniverse_up() {
    let bin = env!("CARGO_BIN_EXE_azbus");
    let mut child = Command::new(bin)
        .args([
            "serve",
            "--in-memory",
            "--shutdown-on-stdin-eof",
            "--amqp-port",
            "0",
            "--http-port",
            "0",
            "--admin-port",
            "0",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn azbus binary");

    // Close stdin immediately; `azbus serve --shutdown-on-stdin-eof` must exit cleanly with status 0.
    drop(child.stdin.take());
    let output = child.wait_with_output().expect("wait for azbus");
    assert!(
        output.status.success(),
        "expected clean exit on stdin EOF, got {:?}, stdout={}",
        output.status,
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn a_log_file_that_cannot_be_opened_stops_the_start() {
    let folder = tempfile::tempdir().expect("folder");
    // With no input, a server that does start stops again at once.
    let output = Command::new(env!("CARGO_BIN_EXE_azbus"))
        .args(["serve", "--in-memory", "--shutdown-on-stdin-eof"])
        .args(["--amqp-port", "0", "--http-port", "0", "--admin-port", "0"])
        .arg("--log-file")
        .arg(folder.path().join("missing").join("azbus.log"))
        .stdin(Stdio::null())
        .output()
        .expect("run azbus");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "started without its log");
    assert!(error.contains("could not open the log file"), "{error}");
    assert!(error.contains("os error"), "the reason is missing: {error}");
}
