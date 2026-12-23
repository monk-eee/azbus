//! Integration tests for opt-in deterministic fault injection (`azuniverse-faults`).

use azbus::auth::AuthOptions;
use azbus::wire::EntityName;
use azbus::{ServerOptions, start_server};
use azbus_amqp::{
    AmqpMessage, Attach, Begin, DeliveryState, Frame, MessageBody, Open, PROTOCOL_AMQP,
    PROTOCOL_SASL, Performative, Role, SaslFrame, Terminus, Transfer,
};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

async fn http_req(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
) -> (u16, BTreeMap<String, String>, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect HTTP");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read");
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("HTTP response");
    let mut lines = head.lines();
    let status = lines
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status")
        .parse::<u16>()
        .expect("u16");
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    (status, headers, resp_body.to_owned())
}

async fn read_amqp_frame(stream: &mut TcpStream) -> Frame {
    let mut header = [0u8; 8];
    stream.read_exact(&mut header).await.expect("frame header");
    let total = Frame::validate_header_size(header, 262_144).expect("valid frame size");
    let mut payload = vec![0u8; total - 8];
    stream.read_exact(&mut payload).await.expect("frame body");
    Frame::decode_parts(header, &payload, 262_144).expect("decode AMQP frame")
}

async fn write_amqp_frame(stream: &mut TcpStream, frame: &Frame) {
    let bytes = frame.encode().expect("encode frame");
    stream.write_all(&bytes).await.expect("write AMQP frame");
    stream.flush().await.expect("flush");
}

fn make_opts(fault_injection: bool, queues: Vec<EntityName>) -> ServerOptions {
    ServerOptions {
        runtime: RuntimeConfig {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            admin_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            location: None,
            seed: None,
            test_clock: TestClockSetting::Off,
            fault_injection,
            fault_seed: Some(42),
            seismograph_monitor: false,
            log: LogSettings {
                level: azuniverse_runtime::LevelFilter::WARN,
                format: LogFormat::Text,
                file: None,
            },
        },
        amqp_port: 0,
        http_port: 0,
        initial_queues: queues,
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
fn fault_routes_are_disabled_by_default_without_opt_in() {
    let boot = BootOptions::new("azbus-fault-off-test");
    block_on_with(&boot, |_| async {
        let server = start_server(&make_opts(false, vec![]), Arc::new(SystemClock))
            .await
            .expect("start server");
        let (status, _, _) = http_req(server.admin_addr, "GET", "/faults", "").await;
        assert_eq!(status, 404);
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn fault_injection_applies_http_and_amqp_rules_deterministically() {
    let boot = BootOptions::new("azbus-fault-on-test");
    block_on_with(&boot, |_| async {
        let server = start_server(
            &make_opts(true, vec![EntityName::parse("flaky-q").expect("q")]),
            Arc::new(SystemClock),
        )
        .await
        .expect("start server");

        // 1. Add a 1-hit HTTP 429 rule with Retry-After: 2 on `/flaky-q`.
        let rule_http = r#"{"service":"servicebus","method":"POST","path_prefix":"/flaky-q","remaining":1,"status":429,"error_code":"ServerBusy","message":"throttled","retry_after_secs":2}"#;
        let (st_add, _, body_add) = http_req(server.admin_addr, "POST", "/faults", rule_http).await;
        assert_eq!(st_add, 201, "body={body_add}");
        let added: JsonValue = serde_json::from_str(&body_add).expect("json");
        assert!(added["id"].as_u64().is_some());

        // First HTTP send returns 429 + Retry-After: 2.
        let (st1, hdrs1, body1) =
            http_req(server.http_addr, "POST", "/flaky-q/messages", "try-1").await;
        assert_eq!(st1, 429, "body={body1}");
        assert_eq!(hdrs1.get("retry-after").map(String::as_str), Some("2"));

        // Second HTTP send succeeds (201) because remaining=1 expired.
        let (st2, _, _) = http_req(server.http_addr, "POST", "/flaky-q/messages", "try-2").await;
        assert_eq!(st2, 201);

        // 2. Add an AMQP 503 rule (`method = "SEND"`) and verify Rejection with `amqp:resource-limit-exceeded`.
        let rule_amqp = r#"{"service":"servicebus","method":"SEND","path_prefix":"/flaky-q","remaining":1,"status":503,"error_code":"ServiceUnavailable","message":"overloaded"}"#;
        let (st_a, _, _) = http_req(server.admin_addr, "POST", "/faults", rule_amqp).await;
        assert_eq!(st_a, 201);

        let mut amqp = TcpStream::connect(server.amqp_addr)
            .await
            .expect("connect AMQP");
        amqp.write_all(&PROTOCOL_SASL).await.expect("sasl hdr");
        let mut hdr = [0u8; 8];
        amqp.read_exact(&mut hdr).await.expect("srv sasl hdr");
        let _ = read_amqp_frame(&mut amqp).await;
        write_amqp_frame(
            &mut amqp,
            &Frame::sasl(
                SaslFrame::Init {
                    mechanism: "ANONYMOUS".to_owned(),
                    initial_response: None,
                    hostname: None,
                }
                .encode(),
            ),
        )
        .await;
        let _ = read_amqp_frame(&mut amqp).await;
        amqp.write_all(&PROTOCOL_AMQP).await.expect("amqp hdr");
        amqp.read_exact(&mut hdr).await.expect("srv amqp hdr");

        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Open(Open {
                    container_id: "fault-client".to_owned(),
                    hostname: None,
                    max_frame_size: 65_536,
                    channel_max: 64,
                    idle_timeout_ms: None,
                })
                .encode(),
            ),
        )
        .await;
        let _ = read_amqp_frame(&mut amqp).await;
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Begin(Begin {
                    remote_channel: None,
                    next_outgoing_id: 0,
                    incoming_window: 100,
                    outgoing_window: 100,
                    handle_max: 64,
                })
                .encode(),
            ),
        )
        .await;
        let _ = read_amqp_frame(&mut amqp).await;
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "tx".to_owned(),
                    handle: 0,
                    role: Role::Sender,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: None,
                    target: Some(Terminus::with_address("flaky-q")),
                    is_coordinator: false,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                    properties: vec![],
                })
                .encode(),
            ),
        )
        .await;
        let _ = read_amqp_frame(&mut amqp).await;
        let _ = read_amqp_frame(&mut amqp).await;

        let msg = AmqpMessage {
            body: MessageBody::Data(vec![b"boom".to_vec()]),
            ..AmqpMessage::default()
        };
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(0),
                    delivery_tag: Some(vec![1]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: msg.encode(),
                })
                .encode(),
            ),
        )
        .await;
        let disp = read_amqp_frame(&mut amqp).await;
        let Performative::Disposition(d) = Performative::decode(&disp.body).expect("disp") else {
            panic!("expected Disposition");
        };
        match d.state {
            Some(DeliveryState::Rejected { error: Some(err) }) => {
                assert_eq!(err.condition, "amqp:resource-limit-exceeded");
            }
            other => panic!("expected Rejected(resource-limit-exceeded), got {other:?}"),
        }

        // Clear all faults via DELETE /faults.
        let (st_clr, _, _) = http_req(server.admin_addr, "DELETE", "/faults", "").await;
        assert_eq!(st_clr, 200);

        server.stop().await;
    })
    .expect("arty boot");
}
