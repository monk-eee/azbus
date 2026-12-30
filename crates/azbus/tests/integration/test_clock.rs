//! `--test-clock` on the real program: the clock moves through the admin server.

use crate::http_guard::serve_command;
use serde_json::{Value as JsonValue, json};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command};

const START_MS: i64 = 1_700_000_000_000;

struct Azbus {
    child: Child,
    http: SocketAddr,
    admin: SocketAddr,
}

impl Azbus {
    fn start(arguments: &[&str]) -> Self {
        let mut child = serve_command()
            .args(["--queue", "orders"])
            .args(arguments)
            .spawn()
            .expect("spawn azbus");
        let mut banner = String::new();
        BufReader::new(child.stdout.as_mut().expect("stdout"))
            .read_line(&mut banner)
            .expect("banner");
        let address = |label: &str| {
            banner
                .split_once(label)
                .and_then(|(_, rest)| rest.split(',').next())
                .and_then(|address| address.trim().parse().ok())
                .expect("address in banner")
        };
        let (http, admin) = (address("AtomPub/WS: http://"), address("Admin: http://"));
        Self { child, http, admin }
    }

    fn call(address: SocketAddr, line: &str, headers: &str, body: &str) -> (u16, String) {
        let mut stream = TcpStream::connect(address).expect("connect");
        write!(
            stream,
            "{line} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        )
        .expect("write");
        let mut text = String::new();
        stream.read_to_string(&mut text).expect("read");
        let status = text
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok());
        let body = text.split_once("\r\n\r\n").map_or("", |(_, body)| body);
        (status.expect("status"), body.to_owned())
    }

    fn admin(&self, line: &str) -> (u16, String) {
        // What the azuniverse host sends when its own clock moves.
        let token = crate::TEST_ADMIN_TOKEN;
        let headers = format!(
            "Authorization: Bearer {token}\r\nx-azuniverse-ui: 1\r\nContent-Type: application/json\r\n"
        );
        let body = if line.starts_with("POST") { "{}" } else { "" };
        Self::call(self.admin, line, &headers, body)
    }

    fn clock(&self, line: &str) -> JsonValue {
        let (status, body) = self.admin(line);
        assert_eq!(status, 200, "{line}: {body}");
        serde_json::from_str(&body).expect("JSON")
    }

    fn send(&self, properties: &str) {
        let headers = format!("BrokerProperties: {properties}\r\n");
        let sent = Self::call(self.http, "POST /orders/messages", &headers, "hello");
        assert_eq!(sent.0, 201, "{}", sent.1);
    }

    fn receive(&self, line: &str) -> u16 {
        Self::call(self.http, line, "", "").0
    }

    fn stop(mut self) {
        drop(self.child.stdin.take());
        assert!(self.child.wait().expect("exit").success());
    }
}

impl Drop for Azbus {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

#[test]
fn cli_readiness_needs_no_token_but_status_does() {
    let azbus = Azbus::start(&["--bind", "0.0.0.0"]);
    assert!(azbus.http.ip().is_unspecified());
    assert!(azbus.admin.ip().is_loopback());
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_azbus"));
        command
            .args(["status", "--in-memory", "--admin-port"])
            .arg(azbus.admin.port().to_string())
            .env_remove("AZBUS_ADMIN_BIND")
            .env_remove("AZBUS_ADMIN_TOKEN")
            .env_remove("AZBUS_ADMIN_TOKEN_FILE");
        command
    };
    let ready = command().arg("--ready").output().expect("check readiness");
    assert!(ready.status.success());
    assert!(ready.stdout.is_empty());
    let missing = command().output().expect("status without token");
    assert!(!missing.status.success());
    let wrong = command()
        .env("AZBUS_ADMIN_TOKEN", "synthetic-incorrect-admin-test-token")
        .output()
        .expect("status with a different token");
    assert!(!wrong.status.success());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("HTTP 401"));

    let folder = tempfile::tempdir().expect("token folder");
    let token_file = folder.path().join("admin-token");
    std::fs::write(&token_file, crate::TEST_ADMIN_TOKEN).expect("write fixture token");
    let status = command()
        .arg("--admin-token-file")
        .arg(token_file)
        .output()
        .expect("status using the token file");
    assert!(status.status.success());
    let status: JsonValue = serde_json::from_slice(&status.stdout).expect("status JSON");
    assert_eq!(status["product"], "azbus");
    azbus.stop();
}

#[test]
fn moving_the_clock_moves_messages() {
    let azbus = Azbus::start(&["--test-clock=2023-11-14T22:13:20Z"]);
    let state = |unix_ms: i64, time: &str, frozen: bool| json!({ "unix_ms": unix_ms, "time": time, "frozen": frozen, "offset_ms": unix_ms - START_MS });
    let start = state(START_MS, "2023-11-14T22:13:20.000Z", true);
    assert_eq!(azbus.clock("GET /clock"), start);

    // A scheduled message arrives when its time comes.
    azbus.send(r#"{"ScheduledEnqueueTimeUtc":"Tue, 14 Nov 2023 23:13:20 GMT"}"#);
    assert_eq!(azbus.receive("DELETE /orders/messages/head"), 204);
    let later = state(START_MS + 3_600_000, "2023-11-14T23:13:20.000Z", true);
    assert_eq!(azbus.clock("POST /clock/advance?by=PT1H"), later);
    assert_eq!(azbus.receive("DELETE /orders/messages/head"), 200);

    // A lock runs out, and then the message itself.
    azbus.send(r#"{"TimeToLive":600}"#);
    assert_eq!(azbus.receive("POST /orders/messages/head"), 201);
    assert_eq!(azbus.receive("POST /orders/messages/head"), 204);
    azbus.clock("POST /clock/advance?by=PT5M");
    assert_eq!(azbus.receive("POST /orders/messages/head"), 201);
    azbus.clock("POST /clock/advance?by=PT5M");
    assert_eq!(azbus.receive("POST /orders/messages/head"), 204);

    let moved = azbus.clock("POST /clock/set?at=2023-11-14T22:13:20.000Z");
    assert_eq!(moved, start);
    for (line, frozen) in [("POST /clock/resume", false), ("POST /clock/freeze", true)] {
        for _ in 0..2 {
            assert_eq!(azbus.clock(line)["frozen"], frozen, "{line}");
        }
    }
    azbus.stop();
}

#[test]
fn the_clock_stays_put_for_mistakes_and_other_websites() {
    let azbus = Azbus::start(&["--test-clock=2023-11-14T22:13:20Z"]);
    for line in [
        "POST /clock/advance",
        "POST /clock/advance?by=1h",
        "POST /clock/advance?by=-PT1H",
        "POST /clock/set",
        "POST /clock/set?at=tomorrow",
        "POST /clock/advance?by=PT1H&by=PT1H",
        "POST /clock/set?at=2030-01-01T00:00:00Z&at=2030-01-01T00:00:00Z",
    ] {
        let (status, body) = azbus.admin(line);
        assert_eq!(status, 400, "{line}: {body}");
        assert!(body.contains("for example"), "{line}: {body}");
    }
    assert_eq!(azbus.admin("GET /clock/advance?by=PT1H").0, 405);
    for headers in ["Origin: https://app.example\r\n", "Origin: null\r\n"] {
        let line = "POST /clock/advance?by=PT1H";
        assert_eq!(
            Azbus::call(azbus.admin, line, headers, "").0,
            403,
            "{headers}"
        );
    }
    assert_eq!(azbus.clock("GET /clock")["unix_ms"], START_MS);
    azbus.stop();
}

#[test]
fn without_the_flag_there_is_no_clock_to_move() {
    for arguments in [&[][..], &["--test-clock=false"]] {
        let azbus = Azbus::start(arguments);
        for line in [
            "GET /clock",
            "POST /clock/set?at=2030-01-01T00:00:00Z",
            "POST /clock/advance?by=PT1H",
            "POST /clock/freeze",
            "POST /clock/resume",
        ] {
            assert_eq!(azbus.admin(line).0, 404, "{line}");
        }
        azbus.stop();
    }
}
