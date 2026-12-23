//! End-to-end tests for dual SAS HMAC-SHA256 / Entra ID (`azuniverse-identity`) auth + RBAC
//! and `--import-ms-config <Config.json>` topology import.

use azbus::auth::{AuthMode, AuthOptions, AuthzMode, Operation, SasRule};
use azbus::ms_config::import_ms_config_str;
use azbus::wire::{EntityName, NewMessage, PropertyValue, ReceiveMode, SubQueue};
use azbus::{ServerOptions, start_server};
use azbus_amqp::{
    AmqpMessage, Attach, Begin, Flow, Frame, MessageBody, MessageProperties, Open, PROTOCOL_AMQP,
    PROTOCOL_SASL, Performative, Role, SaslFrame, Terminus, Transfer, Value,
};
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
    let mut stream = TcpStream::connect(addr).await.expect("connect HTTP");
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
    let (head, resp_body) = text.split_once("\r\n\r\n").expect("HTTP response");
    let mut lines = head.lines();
    let status = lines
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status")
        .parse::<u16>()
        .expect("u16 status");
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

fn server_opts(auth: AuthOptions, queues: Vec<EntityName>) -> ServerOptions {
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
        initial_queues: queues,
        record_dir: None,
        record_sdk: None,
        tls: None,
        auth,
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
fn entra_jwks_managed_identity_and_rbac_enforced_on_http_and_amqp() {
    let boot = BootOptions::new("azbus-entra-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let auth = AuthOptions {
            mode: AuthMode::Jwks,
            authz: AuthzMode::Roles,
            managed_identity: true,
            managed_identity_secret: Some("mi-secret-123".to_owned()),
            managed_identity_roles: vec!["Azure Service Bus Data Sender".to_owned()],
            ..AuthOptions::default()
        };
        let server = start_server(
            &server_opts(auth, vec![EntityName::parse("secure-q").expect("q")]),
            clock.clone(),
        )
        .await
        .expect("start server");

        // 1. OpenID discovery and JWKS are publicly served on port 10041.
        let oidc = http_call(
            server.http_addr,
            "GET",
            "/.well-known/openid-configuration",
            &[],
            "",
        )
        .await;
        assert_eq!(oidc.status, 200);
        let jwks = http_call(server.http_addr, "GET", "/jwks", &[], "").await;
        assert_eq!(jwks.status, 200);
        assert!(jwks.body.contains("\"keys\""));

        // 2. Unauthenticated HTTP request returns 401 with Bearer challenge.
        let unauth = http_call(server.http_addr, "POST", "/secure-q/messages", &[], "hi").await;
        assert_eq!(unauth.status, 401);
        assert!(
            unauth
                .headers
                .get("www-authenticate")
                .is_some_and(|v| v.starts_with("Bearer")),
            "expected WWW-Authenticate Bearer challenge"
        );

        // 3. Mint an ES256 Managed Identity token (Sender-only role).
        let mi = http_call(
            server.http_addr,
            "GET",
            "/metadata/identity/oauth2/token?api-version=2019-08-01&resource=https://servicebus.azure.net",
            &[("X-IDENTITY-HEADER", "mi-secret-123")],
            "",
        )
        .await;
        assert_eq!(mi.status, 200, "body={}", mi.body);
        let mi_json: JsonValue = serde_json::from_str(&mi.body).expect("mi json");
        let jwt = mi_json["access_token"].as_str().expect("access_token");
        let bearer_hdr = format!("Bearer {jwt}");

        // 4. Data Sender can POST /messages (201), but is FORBIDDEN (403) from receiving or AtomPub admin.
        let send_ok = http_call(
            server.http_addr,
            "POST",
            "/secure-q/messages",
            &[("Authorization", &bearer_hdr)],
            "entra-msg",
        )
        .await;
        assert_eq!(send_ok.status, 201);

        let recv_denied = http_call(
            server.http_addr,
            "POST",
            "/secure-q/messages/head",
            &[("Authorization", &bearer_hdr)],
            "",
        )
        .await;
        assert_eq!(recv_denied.status, 403);

        let admin_denied = http_call(
            server.http_addr,
            "GET",
            "/$namespaceinfo",
            &[("Authorization", &bearer_hdr)],
            "",
        )
        .await;
        assert_eq!(admin_denied.status, 403);

        // 5. AMQP `$cbs` rejects forged JWT (401) and accepts valid ES256 JWT (200), then RBAC allows Sender and denies Receiver.
        let mut amqp = TcpStream::connect(server.amqp_addr)
            .await
            .expect("connect AMQP");
        amqp.write_all(&PROTOCOL_SASL).await.expect("sasl hdr");
        let mut hdr = [0u8; 8];
        amqp.read_exact(&mut hdr).await.expect("srv sasl hdr");
        let _mechs = read_amqp_frame(&mut amqp).await;
        write_amqp_frame(
            &mut amqp,
            &Frame::sasl(
                SaslFrame::Init {
                    mechanism: "MSSBCBS".to_owned(),
                    initial_response: None,
                    hostname: None,
                }
                .encode(),
            ),
        )
        .await;
        let _outcome = read_amqp_frame(&mut amqp).await;
        amqp.write_all(&PROTOCOL_AMQP).await.expect("amqp hdr");
        amqp.read_exact(&mut hdr).await.expect("srv amqp hdr");

        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Open(Open {
                    container_id: "entra-amqp".to_owned(),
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

        // Attach $cbs sender + receiver.
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "cbs-tx".to_owned(),
                    handle: 0,
                    role: Role::Sender,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: None,
                    target: Some(Terminus::with_address("$cbs")),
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

        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "cbs-rx".to_owned(),
                    handle: 1,
                    role: Role::Receiver,
                    snd_settle_mode: Some(1),
                    rcv_settle_mode: Some(0),
                    source: Some(Terminus::with_address("$cbs")),
                    target: Some(Terminus::with_address("cbs-reply")),
                    is_coordinator: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    properties: vec![],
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
                Performative::Flow(Flow {
                    next_incoming_id: Some(0),
                    incoming_window: 100,
                    next_outgoing_id: 1,
                    outgoing_window: 100,
                    handle: Some(1),
                    delivery_count: Some(0),
                    link_credit: Some(10),
                    available: None,
                    drain: false,
                    echo: false,
                })
                .encode(),
            ),
        )
        .await;

        // Forged JWT -> CBS returns 401.
        let bad_cbs = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::Ulong(1)),
                reply_to: Some("cbs-reply".to_owned()),
                ..MessageProperties::default()
            }),
            application_properties: vec![
                ("operation".to_owned(), Value::String("put-token".to_owned())),
                ("type".to_owned(), Value::String("jwt".to_owned())),
                ("name".to_owned(), Value::String("secure-q".to_owned())),
            ],
            body: MessageBody::Value(Value::String("not.a.valid.jwt".to_owned())),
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
                    settled: true,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: bad_cbs.encode(),
                })
                .encode(),
            ),
        )
        .await;
        let bad_resp_frame = read_amqp_frame(&mut amqp).await;
        let Performative::Transfer(bad_tx) =
            Performative::decode(&bad_resp_frame.body).expect("cbs resp")
        else {
            panic!("expected CBS response transfer");
        };
        let bad_resp_msg = AmqpMessage::decode(&bad_tx.payload).expect("decode cbs resp");
        let bad_code = bad_resp_msg
            .application_properties
            .iter()
            .find(|(k, _)| k == "status-code")
            .and_then(|(_, v)| v.as_i64());
        assert_eq!(bad_code, Some(401));

        // Valid ES256 JWT -> CBS returns 200.
        let ok_cbs = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::Ulong(2)),
                reply_to: Some("cbs-reply".to_owned()),
                ..MessageProperties::default()
            }),
            application_properties: vec![
                ("operation".to_owned(), Value::String("put-token".to_owned())),
                ("type".to_owned(), Value::String("jwt".to_owned())),
                ("name".to_owned(), Value::String("secure-q".to_owned())),
            ],
            body: MessageBody::Value(Value::String(jwt.to_owned())),
            ..AmqpMessage::default()
        };
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(1),
                    delivery_tag: Some(vec![2]),
                    message_format: 0,
                    settled: true,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: ok_cbs.encode(),
                })
                .encode(),
            ),
        )
        .await;
        let ok_resp_frame = read_amqp_frame(&mut amqp).await;
        let Performative::Transfer(ok_tx) =
            Performative::decode(&ok_resp_frame.body).expect("cbs resp")
        else {
            panic!("expected CBS response transfer");
        };
        let ok_resp_msg = AmqpMessage::decode(&ok_tx.payload).expect("decode cbs resp");
        let ok_code = ok_resp_msg
            .application_properties
            .iter()
            .find(|(k, _)| k == "status-code")
            .and_then(|(_, v)| v.as_i64());
        assert_eq!(ok_code, Some(200));

        // Sender-only role: attaching a Receiver link must detach with `amqp:unauthorized-access`.
        write_amqp_frame(
            &mut amqp,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "rx-denied".to_owned(),
                    handle: 2,
                    role: Role::Receiver,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: Some(Terminus::with_address("secure-q")),
                    target: None,
                    is_coordinator: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    properties: vec![],
                })
                .encode(),
            ),
        )
        .await;
        let _attach = read_amqp_frame(&mut amqp).await;
        let detach = read_amqp_frame(&mut amqp).await;
        let Performative::Detach(d) = Performative::decode(&detach.body).expect("detach") else {
            panic!("expected Detach for unauthorized receiver");
        };
        assert_eq!(
            d.error.as_ref().map(|e| e.condition.as_str()),
            Some("amqp:unauthorized-access")
        );

        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn sas_hmac_and_microsoft_config_json_import_end_to_end() {
    let boot = BootOptions::new("azbus-msconfig-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(TestClock::frozen(
            UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ));
        let root_rule = SasRule::root_manage("RootKey", "local-sas-secret");
        let send_only = SasRule {
            key_name: "SendKey".to_owned(),
            key: "send-only-secret".to_owned(),
            rights: vec![Operation::Send],
        };
        let auth = AuthOptions {
            mode: AuthMode::Sas,
            authz: AuthzMode::Roles,
            sas_rules: vec![root_rule.clone(), send_only.clone()],
            ..AuthOptions::default()
        };
        let server = start_server(&server_opts(auth, vec![]), clock.clone())
            .await
            .expect("start server");

        // Import Microsoft Service Bus Emulator Config.json topology.
        let ms_json = r#"{
          "UserConfig": {
            "Namespaces": [
              {
                "Name": "sbemulatorns",
                "Queues": [
                  {
                    "Name": "archive-q",
                    "Properties": {
                      "LockDuration": "PT1M",
                      "MaxDeliveryCount": 5
                    }
                  },
                  {
                    "Name": "intake-q",
                    "Properties": {
                      "LockDuration": "PT30S",
                      "RequiresDuplicateDetection": true,
                      "DuplicateDetectionHistoryTimeWindow": "PT5M",
                      "ForwardTo": "archive-q"
                    }
                  }
                ],
                "Topics": [
                  {
                    "Name": "ms-topic",
                    "Properties": {
                      "DefaultMessageTimeToLive": "PT1H"
                    },
                    "Subscriptions": [
                      {
                        "Name": "sql-sub",
                        "Properties": {
                          "MaxDeliveryCount": 4
                        },
                        "Rules": [
                          {
                            "Name": "high-priority",
                            "Properties": {
                              "FilterType": "Sql",
                              "SqlFilter": { "SqlExpression": "priority >= 3" },
                              "Action": { "SqlExpression": "SET routed = 'ms-config'" }
                            }
                          }
                        ]
                      },
                      {
                        "Name": "corr-sub",
                        "Properties": {},
                        "Rules": [
                          {
                            "Name": "corr-rule",
                            "Properties": {
                              "FilterType": "Correlation",
                              "CorrelationFilter": {
                                "Label": "invoice",
                                "Properties": { "region": "apac" }
                              }
                            }
                          }
                        ]
                      }
                    ]
                  }
                ]
              }
            ]
          }
        }"#;

        let summary = import_ms_config_str(&server.broker.store, ms_json)
            .await
            .expect("import Config.json");
        assert_eq!(summary.queues, 2);
        assert_eq!(summary.topics, 1);
        assert_eq!(summary.subscriptions, 2);
        assert_eq!(summary.rules, 2);

        // Verify SAS SendKey can POST to `intake-q` (which auto-forwards to `archive-q`),
        // and RootKey can receive it from `archive-q`.
        let send_sas = send_only.sign("http://127.0.0.1/intake-q", 1_700_000_300);
        let root_sas = root_rule.sign("http://127.0.0.1/archive-q", 1_700_000_300);

        let sent = http_call(
            server.http_addr,
            "POST",
            "/intake-q/messages",
            &[("Authorization", &send_sas)],
            "forwarded-via-ms-config",
        )
        .await;
        assert_eq!(sent.status, 201);

        // SendKey is forbidden from receiving (403); RootKey succeeds (200).
        let denied = http_call(
            server.http_addr,
            "DELETE",
            "/archive-q/messages/head",
            &[("Authorization", &send_sas)],
            "",
        )
        .await;
        assert_eq!(denied.status, 403);

        let got = http_call(
            server.http_addr,
            "DELETE",
            "/archive-q/messages/head",
            &[("Authorization", &root_sas)],
            "",
        )
        .await;
        assert_eq!(got.status, 200);
        assert_eq!(got.body, "forwarded-via-ms-config");

        // Verify imported topic SQL & Correlation rules both fire accurately.
        let mut msg = NewMessage {
            subject: Some("invoice".to_owned()),
            body: b"topic-payload".to_vec(),
            ..NewMessage::default()
        };
        msg.application_properties
            .insert("priority".to_owned(), PropertyValue::Int(5));
        msg.application_properties.insert(
            "region".to_owned(),
            PropertyValue::String("apac".to_owned()),
        );
        server
            .broker
            .store
            .publish_to_topic(EntityName::parse("ms-topic").expect("t"), vec![msg])
            .await
            .expect("publish");

        let sql_msgs = server
            .broker
            .store
            .receive(
                EntityName::parse("ms-topic/subscriptions/sql-sub").expect("s"),
                SubQueue::Main,
                ReceiveMode::ReceiveAndDelete,
                1,
            )
            .await
            .expect("recv sql-sub");
        assert_eq!(sql_msgs.len(), 1);
        assert_eq!(
            sql_msgs[0].application_properties.get("routed"),
            Some(&PropertyValue::String("ms-config".to_owned()))
        );

        let corr_msgs = server
            .broker
            .store
            .receive(
                EntityName::parse("ms-topic/subscriptions/corr-sub").expect("s"),
                SubQueue::Main,
                ReceiveMode::ReceiveAndDelete,
                1,
            )
            .await
            .expect("recv corr-sub");
        assert_eq!(corr_msgs.len(), 1);

        server.stop().await;
    })
    .expect("arty boot");
}
