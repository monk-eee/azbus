//! The HTTP and WebSocket listener refuses requests from other websites.

use crate::TEST_ADMIN_TOKEN;
use azbus::auth::{AuthMode, AuthOptions};
use azbus::http_guard::HttpAccess;
use azbus::wire::EntityName;
use azbus::{ServerOptions, start_server};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

const FOREIGN_HOST: &str = "bus.example";
const FOREIGN_ORIGIN: &str = "https://app.example";

fn options(auth: AuthOptions, http_access: HttpAccess) -> ServerOptions {
    ServerOptions {
        runtime: crate::test_runtime(),
        amqp_port: 0,
        http_port: 0,
        initial_queues: vec![EntityName::parse("orders").expect("queue name")],
        record_dir: None,
        record_sdk: None,
        tls: None,
        auth,
        http_access,
        admin_access: azuniverse_runtime::AdminAccess::new(),
        import_ms_config: None,
        events_endpoint: None,
        host_registration: None,
        shutdown_on_stdin_eof: false,
        max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
    }
}

/// Sends exactly the given headers and returns the status and body.
async fn send(addr: SocketAddr, line: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    let mut request = format!("{line} HTTP/1.1\r\nContent-Length: {}\r\n", body.len());
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("write");

    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.expect("response head"));
    }
    let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("status");
    let length = head
        .split_once("content-length: ")
        .and_then(|(_, rest)| rest.lines().next())
        .map_or(0, |value| value.parse().expect("content length"));
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.expect("response body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// Header sets another website could cause, with the setting the refusal must name.
fn foreign(own: &str) -> Vec<(Vec<(&'static str, String)>, &'static str)> {
    let host = |value: &str| ("Host", value.to_owned());
    let origin = |value: &str| ("Origin", value.to_owned());
    vec![
        (vec![host(FOREIGN_HOST)], "--allow-host"),
        (vec![host("127.0.0.1.example")], "--allow-host"),
        (
            vec![
                host(FOREIGN_HOST),
                origin(&format!("http://{FOREIGN_HOST}")),
            ],
            "--allow-host",
        ),
        (vec![], "--allow-host"),
        (vec![host(own), host(own)], "--allow-host"),
        (vec![host("user@localhost")], "--allow-host"),
        (vec![host(own), origin(FOREIGN_ORIGIN)], "--allow-origin"),
        (vec![host(own), origin("null")], "--allow-origin"),
        (
            vec![
                host(own),
                origin(&format!("http://{own}")),
                origin(FOREIGN_ORIGIN),
            ],
            "--allow-origin",
        ),
    ]
}

fn borrowed<'a>(headers: &'a [(&'static str, String)]) -> Vec<(&'a str, &'a str)> {
    headers.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

const UPGRADE: [(&str, &str); 5] = [
    ("Connection", "Upgrade"),
    ("Upgrade", "websocket"),
    ("Sec-WebSocket-Version", "13"),
    ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
    ("Sec-WebSocket-Protocol", "amqp"),
];

#[test]
fn requests_from_other_websites_are_refused_without_side_effects() {
    block_on_with(&BootOptions::new("azbus-guard-http"), |_| async {
        let options = options(AuthOptions::default(), HttpAccess::default());
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let addr = server.http_addr;
        let own = addr.to_string();
        let local = [("Host", own.as_str())];
        let (status, _) = send(addr, "POST /orders/messages", &local, "kept").await;
        assert_eq!(status, 201);

        for (headers, setting) in foreign(&own) {
            let headers = borrowed(&headers);
            for (line, body) in [
                ("POST /orders/messages", "foreign"),
                ("POST /orders/messages/head", ""),
                ("DELETE /orders/messages/head", ""),
                ("PUT /created", ""),
                ("DELETE /orders", ""),
                ("GET /$Resources/Queues", ""),
                ("GET /$namespaceinfo", ""),
            ] {
                let (status, text) = send(addr, line, &headers, body).await;
                assert_eq!(status, 403, "{line} {headers:?}: {text}");
                assert!(text.contains(setting), "{line} {headers:?}: {text}");
            }
            let upgrade = [&headers[..], &UPGRADE[..]].concat();
            let (status, text) = send(addr, "GET /$servicebus/websocket", &upgrade, "").await;
            assert_eq!(status, 403, "upgrade {headers:?}: {text}");
        }

        let (status, _) = send(addr, "GET /created", &local, "").await;
        assert_eq!(status, 404, "no queue was created");
        let receive = "DELETE /orders/messages/head";
        assert_eq!(
            send(addr, receive, &local, "").await,
            (200, "kept".to_owned())
        );
        assert_eq!(
            send(addr, receive, &local, "").await.0,
            204,
            "nothing was sent"
        );
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn local_and_allowed_clients_still_get_in() {
    block_on_with(&BootOptions::new("azbus-guard-allowed"), |_| async {
        let access = HttpAccess {
            hosts: vec![FOREIGN_HOST.parse().expect("host")],
            origins: vec![FOREIGN_ORIGIN.parse().expect("origin")],
        };
        let options = options(AuthOptions::default(), access);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let addr = server.http_addr;
        let port = addr.port();
        for headers in [
            vec![("Host", format!("127.0.0.1:{port}"))],
            vec![("Host", "localhost:55001".to_owned())],
            vec![("Host", "[::1]:55001".to_owned())],
            vec![("Host", "azbus:10041".to_owned())],
            vec![("Host", "host.docker.internal:10041".to_owned())],
            vec![("Host", "orders-ns.servicebus.windows.net".to_owned())],
            vec![("Host", FOREIGN_HOST.to_owned())],
            // The Python SDK sends its own address as the origin.
            vec![
                ("Host", "localhost:55001".to_owned()),
                ("Origin", "https://localhost:55001".to_owned()),
            ],
            vec![
                ("Host", "localhost:55001".to_owned()),
                ("Origin", FOREIGN_ORIGIN.to_owned()),
            ],
        ] {
            let headers = borrowed(&headers);
            let (status, text) = send(addr, "GET /orders", &headers, "").await;
            assert_eq!(status, 200, "{headers:?}: {text}");
            let upgrade = [&headers[..], &UPGRADE[..]].concat();
            let (status, text) = send(addr, "GET /$servicebus/websocket", &upgrade, "").await;
            assert_eq!(status, 101, "upgrade {headers:?}: {text}");
        }
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn the_rule_comes_before_authentication_and_covers_the_local_issuer() {
    block_on_with(&BootOptions::new("azbus-guard-auth"), |_| async {
        let auth = AuthOptions {
            mode: AuthMode::Jwks,
            managed_identity: true,
            managed_identity_secret: Some("mi-secret-123".to_owned()),
            ..AuthOptions::default()
        };
        let options = options(auth, HttpAccess::default());
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let addr = server.http_addr;
        let own = addr.to_string();
        let local = [("Host", own.as_str())];
        let token = "GET /metadata/identity/oauth2/token?api-version=2019-08-01&resource=https://servicebus.azure.net";
        for (line, allowed) in [
            ("GET /.well-known/openid-configuration", 200),
            ("GET /jwks", 200),
            (token, 200),
            ("GET /orders", 401),
        ] {
            let secret = ("X-IDENTITY-HEADER", "mi-secret-123");
            let (status, _) = send(addr, line, &[local[0], secret], "").await;
            assert_eq!(status, allowed, "{line}");
            for (headers, _) in foreign(&own) {
                let mut headers = borrowed(&headers);
                headers.push(secret);
                let (status, text) = send(addr, line, &headers, "").await;
                assert_eq!(status, 403, "{line} {headers:?}: {text}");
            }
        }
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn the_admin_listener_refuses_other_websites_too() {
    block_on_with(&BootOptions::new("azbus-guard-admin"), |_| async {
        let mut options = options(AuthOptions::default(), HttpAccess::default());
        options.runtime.fault_injection = true;
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let data = server.http_addr.to_string();
        let (status, _) = send(
            server.http_addr,
            "POST /orders/messages",
            &[("Host", &data)],
            "private",
        )
        .await;
        assert_eq!(status, 201);

        let addr = server.admin_addr;
        let own = addr.to_string();
        let rule =
            r#"{"service":"servicebus","method":"POST","path_prefix":"/orders","status":503}"#;
        for (headers, _) in foreign(&own) {
            let mut headers = borrowed(&headers);
            headers.push(("Content-Type", "text/plain"));
            for (line, body) in [
                ("GET /admin/peek/orders", ""),
                ("GET /status", ""),
                ("POST /faults", rule),
                ("GET /faults", ""),
            ] {
                let (status, text) = send(addr, line, &headers, body).await;
                assert_eq!(status, 403, "{line} {headers:?}: {text}");
                assert!(!text.contains("private"), "{line} {headers:?}: {text}");
            }
        }

        let local = [("Host", own.as_str())];
        for (line, body) in [
            ("GET /status", ""),
            ("GET /admin/peek/orders", ""),
            ("POST /faults", rule),
        ] {
            let (status, text) = send(addr, line, &local, body).await;
            assert_eq!(status, 401, "{line}");
            assert!(!text.contains("private"), "{line}");
        }
        let wrong = [local[0], ("Authorization", "Bearer a-different-token")];
        assert_eq!(send(addr, "GET /status", &wrong, "").await.0, 401);

        let bearer = format!("Bearer {TEST_ADMIN_TOKEN}");
        let local = [local[0], ("Authorization", bearer.as_str())];
        let (status, rules) = send(addr, "GET /faults", &local, "").await;
        assert_eq!(status, 200);
        assert!(!rules.contains("503"), "a rule was added: {rules}");
        let (status, text) = send(addr, "GET /admin/peek/orders", &local, "").await;
        assert_eq!(status, 200, "{text}");
        let (status, text) = send(addr, "POST /faults", &local, rule).await;
        assert_eq!(status, 201, "{text}");
        // Container probes send their own host name.
        let probe = [("Host", FOREIGN_HOST)];
        assert_eq!(send(addr, "GET /readyz", &probe, "").await.0, 200);
        server.stop().await;
    })
    .expect("arty boot");
}

pub(crate) fn serve_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_azbus"));
    command
        .args(["serve", "--in-memory", "--shutdown-on-stdin-eof"])
        .args(["--amqp-port", "0", "--http-port", "0", "--admin-port", "0"])
        .env_remove("AZUNIVERSE_ADMIN_URL")
        .env_remove("AZBUS_ADMIN_BIND")
        .env_remove("AZBUS_ADMIN_TOKEN_FILE")
        .env("AZBUS_ADMIN_TOKEN", TEST_ADMIN_TOKEN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

#[test]
fn flags_and_environment_add_names_together() {
    let mut child = serve_command()
        .args(["--allow-host", "flag.example"])
        .args(["--allow-origin", "http://localhost:3000"])
        .args(["--allow-admin-host", "admin-flag.example"])
        .env("AZBUS_ALLOW_ADMIN_HOST", "admin-env.example")
        .env("AZBUS_ALLOW_HOST", "env1.example, env2.example")
        .env("AZBUS_ALLOW_ORIGIN", "http://localhost:4000")
        .spawn()
        .expect("spawn azbus");
    let mut banner = String::new();
    BufReader::new(child.stdout.as_mut().expect("stdout"))
        .read_line(&mut banner)
        .expect("banner");
    let addr: SocketAddr = banner
        .split_once("http://")
        .and_then(|(_, rest)| rest.split(',').next())
        .and_then(|addr| addr.parse().ok())
        .expect("HTTP address in banner");
    let admin: SocketAddr = banner
        .rsplit_once("Admin: http://")
        .and_then(|(_, addr)| addr.trim().parse().ok())
        .expect("admin address in banner");

    let status_at = |addr: SocketAddr, path: &str, host: &str, origin: &str| {
        let mut stream = std::net::TcpStream::connect(addr).expect("connect");
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: {host}\r\n{origin}Connection: close\r\n\r\n"
        )
        .expect("write");
        let mut text = String::new();
        stream.read_to_string(&mut text).expect("read");
        text.split_whitespace().nth(1).map(str::to_owned)
    };
    let status = |host: &str, origin: &str| status_at(addr, "/$namespaceinfo", host, origin);
    let bearer = format!("Authorization: Bearer {TEST_ADMIN_TOKEN}\r\n");
    let admin_status = |host: &str| status_at(admin, "/status", host, &bearer);
    let results = [
        status("flag.example", ""),
        status("env1.example", ""),
        status("env2.example", ""),
        status("localhost", "Origin: http://localhost:3000\r\n"),
        status("localhost", "Origin: http://localhost:4000\r\n"),
        status("other.example", ""),
        status("localhost", "Origin: http://localhost:5000\r\n"),
        admin_status("admin-flag.example"),
        admin_status("admin-env.example"),
        // Each listener has its own names.
        admin_status("flag.example"),
        status("admin-flag.example", ""),
    ];
    drop(child.stdin.take());
    assert!(child.wait().expect("exit").success());
    let expected = [
        "200", "200", "200", "200", "200", "403", "403", "200", "200", "403", "403",
    ];
    assert_eq!(results.map(|s| s.expect("status")), expected);
}

#[test]
fn an_invalid_setting_stops_startup_and_is_named() {
    for (name, value) in [
        ("AZBUS_ALLOW_HOST", "*.example"),
        ("AZBUS_ALLOW_ORIGIN", "null"),
        ("AZBUS_ALLOW_ADMIN_HOST", "http://admin.example"),
    ] {
        let output = serve_command()
            .env(name, value)
            .stdin(Stdio::null())
            .output()
            .expect("run azbus");
        assert!(!output.status.success(), "{name}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(name), "{stderr}");
    }
}
