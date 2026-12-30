//! Integration tests for `azuniverse up --with azbus` host registration and `--shutdown-on-stdin-eof`.

use crate::TEST_ADMIN_TOKEN;
use crate::http_guard::serve_command;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{AdminClient, AdminToken, exec};
use serde_json::Value as JsonValue;
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

#[test]
fn registers_and_deregisters_with_supervising_azuniverse_host() {
    const HOST_TOKEN: &str = "synthetic-supervisor-admin-test-token-only";
    let boot = BootOptions::new("azbus-host-reg-test");
    block_on_with(&boot, |_| async {
        let host_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock azuniverse host");
        let host_addr = host_listener.local_addr().expect("host addr");
        let (tx, mut rx) = mpsc::channel(2);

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
                            let authorized = head.lines().any(|line| {
                                line.split_once(':').is_some_and(|(key, value)| {
                                    key.eq_ignore_ascii_case("authorization")
                                        && value.trim() == format!("Bearer {HOST_TOKEN}")
                                })
                            });
                            let _ = tx
                                .send((
                                    method, path, has_mutation_hdr, authorized, body[..content_len].to_owned(),
                                ))
                                .await;
                            let status = if authorized && has_mutation_hdr {
                                "200 OK"
                            } else {
                                "401 Unauthorized"
                            };
                            let response = format!(
                                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                            let _ = sock.write_all(response.as_bytes()).await;
                            break;
                        }
                    }
                }
            }
        });

        let directory = tempfile::tempdir().expect("token folder");
        let token_file = directory.path().join("host-admin-token");
        std::fs::write(&token_file, HOST_TOKEN).expect("write fixture token");
        let mut child = serve_command()
            .env("AZUNIVERSE_ADMIN_URL", format!("http://{host_addr}"))
            .env_remove("AZUNIVERSE_ADMIN_TOKEN")
            .env("AZUNIVERSE_ADMIN_TOKEN_FILE", token_file)
            .spawn()
            .expect("start server");

        let (method, path, has_hdr, authorized, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("register timeout")
            .expect("register request");
        assert_eq!(method, "POST");
        assert_eq!(path, "/discovery/register");
        assert!(has_hdr, "expected x-azuniverse-ui header on registration");
        assert!(authorized, "registration did not use the supervising host's token");
        let parsed: JsonValue = serde_json::from_str(&body).expect("register json");
        assert_eq!(parsed["name"].as_str(), Some("azbus"));
        assert_eq!(parsed["admin_token"].as_str(), Some(TEST_ADMIN_TOKEN));
        assert!(parsed["endpoints"][0]["port"].as_u64().is_some_and(|port| port != 0));
        assert_eq!(
            parsed["connection_strings"][0]["env"].as_str(),
            Some("SERVICEBUS_CONNECTION_STRING")
        );

        let admin_url = parsed["admin_url"].as_str().expect("registered admin URL");
        let token = AdminToken::parse(TEST_ADMIN_TOKEN).expect("Azbus fixture token");
        let client = AdminClient::new(admin_url, Some(token));
        let response = exec::spawn_blocking(move || client.get("/status"))
            .await
            .expect("admin callback task")
            .expect("admin callback");
        assert_eq!(response.status, 200);

        drop(child.stdin.take());
        let (d_method, d_path, d_hdr, authorized, _) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("deregister timeout")
            .expect("deregister request");
        assert_eq!(d_method, "DELETE");
        assert_eq!(d_path, "/discovery/register/azbus");
        assert!(d_hdr, "expected x-azuniverse-ui header on deregistration");
        assert!(authorized, "deregistration did not use the supervising host's token");

        let _ = host_task.await;
        let output = child.wait_with_output().expect("wait for server");
        assert!(output.status.success());
        for output in [output.stdout, output.stderr] {
            let text = String::from_utf8_lossy(&output);
            assert!(!text.contains(HOST_TOKEN) && !text.contains(TEST_ADMIN_TOKEN));
        }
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
