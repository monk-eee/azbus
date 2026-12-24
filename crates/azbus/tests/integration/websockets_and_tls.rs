//! End-to-end AMQP-over-WebSockets (`/$servicebus/websocket`) and `azuniverse-tls`
//! (AMQPS + HTTPS AtomPub/Data Plane) integration tests on `arty`.

use azbus::wire::EntityName;
use azbus::{ServerOptions, start_server};
use azbus_amqp::{
    AmqpMessage, Attach, Begin, DeliveryState, Flow, Frame, FrameType, MessageBody,
    MessageProperties, Open, PROTOCOL_AMQP, PROTOCOL_SASL, Performative, Role, SaslCode, SaslFrame,
    Terminus, Transfer, Value,
};
use azuniverse_clock::{Clock, SystemClock, TestClock, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{LogFormat, LogSettings, RuntimeConfig, TestClockSetting};
use rustls::pki_types::{CertificateDer, ServerName};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

fn base_options(tls: Option<azuniverse_tls::Settings>, queues: Vec<EntityName>) -> ServerOptions {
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
        tls,
        auth: azbus::auth::AuthOptions::default(),
        http_access: azbus::http_guard::HttpAccess::default(),
        admin_access: azuniverse_runtime::AdminAccess::new(),
        import_ms_config: None,
        events_endpoint: None,
        host_admin_url: None,
        shutdown_on_stdin_eof: false,
        max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
    }
}

/// Encodes one masked client-to-server RFC 6455 binary WebSocket frame.
fn encode_ws_client_binary(payload: &[u8]) -> Vec<u8> {
    let mask = [0x37u8, 0xfa, 0x21, 0x3d];
    let mut out = Vec::with_capacity(14 + payload.len());
    out.push(0x82); // FIN=1, opcode=Binary(2)
    let len = payload.len();
    if len < 126 {
        #[allow(clippy::cast_possible_truncation)]
        out.push(0x80 | (len as u8));
    } else if len <= 0xffff {
        out.push(0x80 | 126);
        #[allow(clippy::cast_possible_truncation)]
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0x80 | 127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(&mask);
    for (i, byte) in payload.iter().enumerate() {
        out.push(byte ^ mask[i % 4]);
    }
    out
}

/// Reads one unmasked server-to-client RFC 6455 binary WebSocket frame.
async fn read_ws_server_binary<S: AsyncRead + Unpin>(stream: &mut S) -> Vec<u8> {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).await.expect("ws frame header");
    let opcode = head[0] & 0x0f;
    assert_eq!(opcode, 2, "expected binary WS frame, got opcode {opcode}");
    assert_eq!(head[1] & 0x80, 0, "server WS frames must be unmasked");
    let len_code = head[1] & 0x7f;
    let len = match len_code {
        0..=125 => usize::from(len_code),
        126 => {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await.expect("ws len16");
            usize::from(u16::from_be_bytes(ext))
        }
        _ => {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await.expect("ws len64");
            usize::try_from(u64::from_be_bytes(ext)).expect("ws len fits usize")
        }
    };
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.expect("ws payload");
    payload
}

async fn read_exact_ws_bytes<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    need: usize,
) -> Vec<u8> {
    while buf.len() < need {
        let chunk = read_ws_server_binary(stream).await;
        buf.extend_from_slice(&chunk);
    }
    let rest = buf.split_off(need);
    std::mem::replace(buf, rest)
}

async fn read_ws_amqp_frame<S: AsyncRead + Unpin>(stream: &mut S, buf: &mut Vec<u8>) -> Frame {
    let hdr_vec = read_exact_ws_bytes(stream, buf, 8).await;
    let hdr: [u8; 8] = hdr_vec.try_into().expect("8-byte header");
    let total = Frame::validate_header_size(hdr, 262_144).expect("valid frame size");
    let tail = read_exact_ws_bytes(stream, buf, total - 8).await;
    Frame::decode_parts(hdr, &tail, 262_144).expect("decode AMQP frame from WS")
}

async fn read_amqp_frame<S: AsyncRead + Unpin>(stream: &mut S) -> Frame {
    let mut header = [0u8; 8];
    stream.read_exact(&mut header).await.expect("frame header");
    let total = Frame::validate_header_size(header, 262_144).expect("valid frame size");
    let mut payload = vec![0u8; total - 8];
    stream.read_exact(&mut payload).await.expect("frame body");
    Frame::decode_parts(header, &payload, 262_144).expect("decode AMQP frame")
}

async fn write_amqp_frame<S: AsyncWrite + Unpin>(stream: &mut S, frame: &Frame) {
    let bytes = frame.encode().expect("encode frame");
    stream.write_all(&bytes).await.expect("write AMQP frame");
    stream.flush().await.expect("flush AMQP frame");
}

fn data_msg(id: &str, payload: &[u8]) -> AmqpMessage {
    AmqpMessage {
        properties: Some(MessageProperties {
            message_id: Some(Value::String(id.to_owned())),
            ..MessageProperties::default()
        }),
        body: MessageBody::Data(vec![payload.to_vec()]),
        ..AmqpMessage::default()
    }
}

fn build_client_tls(ca_pem: &str) -> TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    let pem_blocks = extract_pem_der_blocks(ca_pem);
    assert!(!pem_blocks.is_empty(), "expected CA certificate PEM block");
    for der in pem_blocks {
        roots
            .add(CertificateDer::from(der))
            .expect("add generated CA cert to rustls RootCertStore");
    }
    #[allow(deprecated)] // Ring-only crypto policy across Azuniverse (azuniverse-tls / ADR-0004).
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(cfg))
}

fn extract_pem_der_blocks(pem: &str) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut in_block = false;
    let mut b64 = String::new();
    for line in pem.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("-----BEGIN CERTIFICATE-----") {
            in_block = true;
            b64.clear();
        } else if trimmed.starts_with("-----END CERTIFICATE-----") {
            in_block = false;
            out.push(base64_decode(&b64));
        } else if in_block {
            b64.push_str(trimmed);
        }
    }
    out
}

fn base64_decode(input: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;
    for b in input.bytes() {
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' | b'\r' | b'\n' | b' ' | b'\t' => continue,
            other => panic!("unexpected base64 byte {other}"),
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            #[allow(clippy::cast_possible_truncation)]
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    out
}

/// The path and subprotocol each official SDK asks for. Clients close the connection
/// when the server doesn't answer with their subprotocol.
#[test]
fn websocket_upgrade_accepts_every_sdk_path_and_subprotocol() {
    block_on_with(&BootOptions::new("azbus-ws-sdk-test"), |_| async {
        let server = start_server(&base_options(None, vec![]), Arc::new(SystemClock))
            .await
            .expect("start server");
        for (path, protocol) in [
            ("/$servicebus/websocket/", "amqp"),     // .NET
            ("/$servicebus/websocket", "amqp"),      // Go
            ("/$servicebus/websocket", "AMQPWSB10"), // Java, JavaScript, Python
        ] {
            let mut stream = TcpStream::connect(server.http_addr).await.expect("connect");
            let upgrade = format!(
                "GET {path} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\n\
                 Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
                 Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {protocol}\r\n\r\n",
                server.http_addr
            );
            stream.write_all(upgrade.as_bytes()).await.expect("write");
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.expect("response head"));
            }
            let head = String::from_utf8_lossy(&head);
            assert!(
                head.starts_with("HTTP/1.1 101"),
                "{path} {protocol}: {head}"
            );
            assert!(
                head.contains(&format!("sec-websocket-protocol: {protocol}\r\n")),
                "{path} {protocol}: {head}"
            );
        }
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn amqp_over_websockets_sends_and_receives_message() {
    let boot = BootOptions::new("azbus-ws-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(SystemClock);
        let opts = base_options(None, vec![EntityName::parse("ws-orders").expect("q")]);
        let server = start_server(&opts, clock).await.expect("start server");

        let mut stream = TcpStream::connect(server.http_addr)
            .await
            .expect("connect WS");
        let upgrade = format!(
            "GET /$servicebus/websocket HTTP/1.1\r\n\
             Host: {}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Protocol: amqp\r\n\r\n",
            server.http_addr
        );
        stream
            .write_all(upgrade.as_bytes())
            .await
            .expect("write upgrade");

        let mut resp_bytes = Vec::new();
        let mut byte = [0u8; 1];
        while !resp_bytes.ends_with(b"\r\n\r\n") {
            stream
                .read_exact(&mut byte)
                .await
                .expect("read upgrade resp");
            resp_bytes.push(byte[0]);
        }
        let resp_head = String::from_utf8_lossy(&resp_bytes);
        assert!(
            resp_head.starts_with("HTTP/1.1 101"),
            "expected 101 Switching Protocols, got: {resp_head}"
        );
        assert!(
            resp_head
                .to_ascii_lowercase()
                .contains("sec-websocket-protocol: amqp"),
            "expected amqp subprotocol, got: {resp_head}"
        );

        let mut rx_buf = Vec::new();

        // 1. SASL ANONYMOUS over WS binary frames.
        stream
            .write_all(&encode_ws_client_binary(&PROTOCOL_SASL))
            .await
            .expect("ws sasl hdr");
        let srv_sasl_hdr = read_exact_ws_bytes(&mut stream, &mut rx_buf, 8).await;
        assert_eq!(srv_sasl_hdr, PROTOCOL_SASL);
        let mechs = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        assert_eq!(mechs.frame_type, FrameType::Sasl);

        let sasl_init = Frame::sasl(
            SaslFrame::Init {
                mechanism: "ANONYMOUS".to_owned(),
                initial_response: None,
                hostname: None,
            }
            .encode(),
        );
        stream
            .write_all(&encode_ws_client_binary(
                &sasl_init.encode().expect("encode sasl init"),
            ))
            .await
            .expect("ws sasl init");
        let outcome = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        let SaslFrame::Outcome { code, .. } = SaslFrame::decode(&outcome.body).expect("outcome")
        else {
            panic!("expected SaslOutcome");
        };
        assert_eq!(code, SaslCode::Ok);

        // 2. AMQP Open + Begin + Sender Attach over WS.
        let mut batch = Vec::new();
        batch.extend_from_slice(&PROTOCOL_AMQP);
        batch.extend_from_slice(
            &Frame::amqp(
                0,
                Performative::Open(Open {
                    container_id: "ws-client".to_owned(),
                    hostname: Some("localhost".to_owned()),
                    max_frame_size: 65_536,
                    channel_max: 64,
                    idle_timeout_ms: None,
                })
                .encode(),
            )
            .encode()
            .expect("open"),
        );
        batch.extend_from_slice(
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
            )
            .encode()
            .expect("begin"),
        );
        batch.extend_from_slice(
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "ws-tx".to_owned(),
                    handle: 0,
                    role: Role::Sender,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: None,
                    target: Some(Terminus::with_address("ws-orders")),
                    is_coordinator: false,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                    properties: vec![],
                })
                .encode(),
            )
            .encode()
            .expect("attach"),
        );
        stream
            .write_all(&encode_ws_client_binary(&batch))
            .await
            .expect("ws open/begin/attach");

        assert_eq!(
            read_exact_ws_bytes(&mut stream, &mut rx_buf, 8).await,
            PROTOCOL_AMQP
        );
        // Drain server Open, Begin, Attach, Flow.
        for _ in 0..4 {
            let _ = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        }

        // Send a message over WS.
        let msg = data_msg("ws-1", b"hello-over-ws");
        let tx = Frame::amqp(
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
        );
        stream
            .write_all(&encode_ws_client_binary(&tx.encode().expect("tx")))
            .await
            .expect("ws send");
        let disp = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        let Performative::Disposition(d) = Performative::decode(&disp.body).expect("disp") else {
            panic!("expected Disposition");
        };
        assert_eq!(d.state, Some(DeliveryState::Accepted));

        // Attach receiver + Flow(1) over WS and verify payload arrives intact.
        let mut rx_req = Vec::new();
        rx_req.extend_from_slice(
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "ws-rx".to_owned(),
                    handle: 1,
                    role: Role::Receiver,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: Some(Terminus::with_address("ws-orders")),
                    target: None,
                    is_coordinator: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    properties: vec![],
                })
                .encode(),
            )
            .encode()
            .expect("rx attach"),
        );
        rx_req.extend_from_slice(
            &Frame::amqp(
                0,
                Performative::Flow(Flow {
                    next_incoming_id: Some(0),
                    incoming_window: 100,
                    next_outgoing_id: 1,
                    outgoing_window: 100,
                    handle: Some(1),
                    delivery_count: Some(0),
                    link_credit: Some(1),
                    available: None,
                    drain: false,
                    echo: false,
                })
                .encode(),
            )
            .encode()
            .expect("rx flow"),
        );
        stream
            .write_all(&encode_ws_client_binary(&rx_req))
            .await
            .expect("ws rx attach+flow");

        let _attach_resp = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        let received = read_ws_amqp_frame(&mut stream, &mut rx_buf).await;
        let Performative::Transfer(rx_tx) = Performative::decode(&received.body).expect("rx tx")
        else {
            panic!("expected Transfer");
        };
        let decoded = AmqpMessage::decode(&rx_tx.payload).expect("decode msg");
        assert_eq!(
            decoded.body,
            MessageBody::Data(vec![b"hello-over-ws".to_vec()])
        );

        server.stop().await;
    })
    .expect("arty boot");
}

fn amqp_bytes(performative: &Performative) -> Vec<u8> {
    Frame::amqp(0, performative.encode())
        .encode()
        .expect("frame")
}

fn attach(name: &str, handle: u32, role: Role, queue: &str) -> Performative {
    let queue = Some(Terminus::with_address(queue));
    let (source, target) = match role {
        Role::Sender => (None, queue),
        Role::Receiver => (queue, None),
    };
    Performative::Attach(Attach {
        name: name.to_owned(),
        handle,
        role,
        snd_settle_mode: None,
        rcv_settle_mode: None,
        source,
        target,
        is_coordinator: false,
        initial_delivery_count: (role == Role::Sender).then_some(0),
        max_message_size: None,
        properties: vec![],
    })
}

async fn open_websocket(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    upgrade(&mut stream, addr).await;
    stream
}

async fn upgrade<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S, addr: SocketAddr) {
    let upgrade = format!(
        "GET /$servicebus/websocket HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\n\
         Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: amqp\r\n\r\n"
    );
    stream.write_all(upgrade.as_bytes()).await.expect("upgrade");
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.expect("response head"));
    }
    assert!(head.starts_with(b"HTTP/1.1 101"));
}

#[test]
fn a_large_websocket_send_survives_activity_on_other_queues() {
    block_on_with(&BootOptions::new("azbus-ws-large-send-test"), |_| async {
        let queue = || EntityName::parse("up").expect("queue");
        let options = base_options(None, vec![queue()]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start server");
        let mut stream = open_websocket(server.http_addr).await;
        let body = vec![b'x'; 200_000];
        let mut wire = PROTOCOL_AMQP.to_vec();
        for performative in [
            Performative::Open(Open {
                container_id: "ws-large".to_owned(),
                hostname: None,
                max_frame_size: 262_144,
                channel_max: 8,
                idle_timeout_ms: None,
            }),
            Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 2048,
                outgoing_window: 2048,
                handle_max: 8,
            }),
            attach("up", 0, Role::Sender, "up"),
            Performative::Transfer(Transfer {
                handle: 0,
                delivery_id: Some(0),
                delivery_tag: Some(vec![1]),
                message_format: 0,
                settled: false,
                more: false,
                state: None,
                aborted: false,
                payload: data_msg("up", &body).encode(),
            }),
        ] {
            wire.extend(amqp_bytes(&performative));
        }
        for piece in wire.chunks(997) {
            let sent = stream.write_all(&encode_ws_client_binary(piece)).await;
            sent.expect("the broker closed the connection");
            tokio::time::sleep(std::time::Duration::from_micros(200)).await;
            server.broker.notify_waiters();
        }

        let mut buffer = Vec::new();
        read_exact_ws_bytes(&mut stream, &mut buffer, 8).await;
        let state = loop {
            let frame = read_ws_amqp_frame(&mut stream, &mut buffer).await;
            let reply = Performative::decode(&frame.body).expect("performative");
            if let Performative::Disposition(disposition) = reply {
                break disposition.state;
            }
        };
        assert_eq!(state, Some(DeliveryState::Accepted));
        let first = azbus::wire::SequenceNumber(0);
        let main = azbus::wire::SubQueue::Main;
        let stored = server.broker.store.peek(queue(), main, first, 10);
        let stored = stored.await.expect("peek");
        assert!(stored.len() == 1 && stored[0].body == body);
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn websocket_carries_large_messages_both_ways_at_once() {
    const COUNT: u32 = 30;
    const SIZE: usize = 100_000;
    block_on_with(&BootOptions::new("azbus-ws-duplex-test"), |_| async {
        let queue = |name: &str| EntityName::parse(name).expect("queue");
        let options = base_options(None, vec![queue("up"), queue("down")]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start server");
        let waiting = (0..COUNT)
            .map(|_| azbus::wire::NewMessage {
                body: vec![b'd'; SIZE],
                ..azbus::wire::NewMessage::default()
            })
            .collect();
        let store = &server.broker.store;
        store.enqueue(queue("down"), waiting).await.expect("fill");

        let (mut read, mut write) = open_websocket(server.http_addr).await.into_split();
        let mut setup = PROTOCOL_AMQP.to_vec();
        for performative in [
            Performative::Open(Open {
                container_id: "ws-duplex".to_owned(),
                hostname: None,
                max_frame_size: 262_144,
                channel_max: 8,
                idle_timeout_ms: None,
            }),
            Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 0,
                incoming_window: 2048,
                outgoing_window: 2048,
                handle_max: 8,
            }),
            attach("up", 0, Role::Sender, "up"),
            attach("down", 1, Role::Receiver, "down"),
            Performative::Flow(Flow {
                next_incoming_id: Some(1),
                incoming_window: 2048,
                next_outgoing_id: 0,
                outgoing_window: 2048,
                handle: Some(1),
                delivery_count: Some(0),
                link_credit: Some(COUNT),
                available: None,
                drain: false,
                echo: false,
            }),
        ] {
            setup.extend(amqp_bytes(&performative));
        }
        let sending = azuniverse_runtime::exec::spawn(async move {
            write
                .write_all(&encode_ws_client_binary(&setup))
                .await
                .expect("setup");
            for id in 0..COUNT {
                let transfer = amqp_bytes(&Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(id),
                    delivery_tag: Some(id.to_be_bytes().to_vec()),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: data_msg("up", &vec![b'u'; SIZE]).encode(),
                }));
                write
                    .write_all(&encode_ws_client_binary(&transfer))
                    .await
                    .expect("send");
            }
            write
        });

        let (mut accepted, mut received) = (0, 0);
        let both_ways = async {
            let mut buffer = Vec::new();
            read_exact_ws_bytes(&mut read, &mut buffer, 8).await;
            while accepted < COUNT || received < COUNT {
                let frame = read_ws_amqp_frame(&mut read, &mut buffer).await;
                match Performative::decode(&frame.body).expect("performative") {
                    Performative::Disposition(d) => {
                        assert_eq!(d.state, Some(DeliveryState::Accepted));
                        accepted += d.last.unwrap_or(d.first) - d.first + 1;
                    }
                    Performative::Transfer(t) if !t.more => received += 1,
                    _ => {}
                }
            }
        };
        let finished = tokio::time::timeout(std::time::Duration::from_secs(60), both_ways).await;
        assert!(
            finished.is_ok(),
            "stuck after {accepted} accepted and {received} received"
        );
        drop(sending.await.expect("sender"));
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn a_client_that_closes_the_websocket_gets_a_close_back() {
    block_on_with(&BootOptions::new("azbus-ws-close-test"), |_| async {
        let options = base_options(None, vec![]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let mut stream = open_websocket(server.http_addr).await;
        // A masked close frame with code 1000.
        stream
            .write_all(&[0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8])
            .await
            .expect("close");
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await.expect("clean end");
        assert_eq!(reply, [0x88, 0x02, 0x03, 0xe8]);
        server.stop().await;
    })
    .expect("arty boot");
}

/// The Java SDK never stops if Azbus closes the WebSocket first.
#[test]
fn a_client_that_closes_amqp_closes_the_websocket_first() {
    block_on_with(&BootOptions::new("azbus-ws-leave-test"), |_| async {
        let options = base_options(None, vec![]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let mut stream = open_websocket(server.http_addr).await;
        let session = encode_ws_client_binary(&open_and_close());
        stream.write_all(&session).await.expect("session");
        let mut replies = Vec::new();
        let closed = amqp_bytes(&Performative::Close { error: None });
        while !replies.ends_with(&closed) {
            replies.extend(read_ws_server_binary(&mut stream).await);
        }
        stream
            .write_all(&[0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8])
            .await
            .expect("close");
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).await.expect("clean end");
        // The code shows that this answers the client. Azbus's own close has none.
        assert_eq!(reply, [0x88, 0x02, 0x03, 0xe8]);
        server.stop().await;
    })
    .expect("arty boot");
}

fn open_and_close() -> Vec<u8> {
    let open = Performative::Open(Open {
        container_id: "close".to_owned(),
        hostname: None,
        max_frame_size: 65_536,
        channel_max: 0,
        idle_timeout_ms: None,
    });
    let mut session = PROTOCOL_AMQP.to_vec();
    session.extend(amqp_bytes(&open));
    session.extend(amqp_bytes(&Performative::Close { error: None }));
    session
}

/// A TLS client reports an error, or keeps waiting, if the server leaves without saying so.
#[test]
fn tls_connections_end_with_close_notify() {
    block_on_with(&BootOptions::new("azbus-tls-close-test"), |_| async {
        let options = base_options(Some(azuniverse_tls::Settings::Generate), vec![]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let connector = build_client_tls(server.ca_certificate_pem.as_deref().expect("CA"));
        let session = open_and_close();
        let upgrade = format!(
            "GET /$servicebus/websocket HTTP/1.1\r\nHost: localhost:{}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: amqp\r\n\r\n",
            server.http_addr.port()
        );
        let mut websocket = upgrade.into_bytes();
        websocket.extend(encode_ws_client_binary(&session));
        websocket.extend([0x88, 0x80, 0, 0, 0, 0]);
        for (addr, request) in [(server.amqp_addr, session), (server.http_addr, websocket)] {
            let tcp = TcpStream::connect(addr).await.expect("connect");
            let name = ServerName::try_from("localhost").expect("name");
            let mut tls = connector.connect(name, tcp).await.expect("handshake");
            tls.write_all(&request).await.expect("request");
            // Fails with `UnexpectedEof` if the connection ends without `close_notify`.
            let end = tls.read_to_end(&mut Vec::new()).await;
            assert!(end.is_ok(), "{addr}: {end:?}");
        }
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn tls_generate_serves_amqps_and_https_atompub_with_local_ca() {
    let boot = BootOptions::new("azbus-tls-test");
    block_on_with(&boot, |_| async {
        let clock = Arc::new(SystemClock);
        let opts = base_options(Some(azuniverse_tls::Settings::Generate), vec![]);
        let server = start_server(&opts, clock).await.expect("start TLS server");
        assert!(server.is_tls);
        let ca_pem = server
            .ca_certificate_pem
            .as_deref()
            .expect("generated CA PEM");
        assert!(
            server
                .ca_pem_path
                .as_ref()
                .is_some_and(|p| p.is_file()),
            "expected azbus-ca.pem to be written"
        );

        let connector = build_client_tls(ca_pem);

        // 1. Create queue `tls-q` over real HTTPS AtomPub on port `http_addr`.
        {
            let tcp = TcpStream::connect(server.http_addr)
                .await
                .expect("connect HTTPS");
            let mut tls = connector
                .connect(ServerName::try_from("localhost").expect("san"), tcp)
                .await
                .expect("HTTPS TLS handshake");
            let body = "<QueueDescription/>";
            let req = format!(
                "PUT /tls-q?api-version=2021-05 HTTP/1.1\r\nHost: localhost:{}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                server.http_addr.port(),
                body.len()
            );
            tls.write_all(req.as_bytes()).await.expect("write HTTPS");
            let mut resp = String::new();
            tls.read_to_string(&mut resp).await.expect("read HTTPS");
            assert!(resp.starts_with("HTTP/1.1 201"), "unexpected HTTPS response: {resp}");
            assert!(resp.contains("https://localhost:"));
        }

        // 2. Send a message to `tls-q` over real AMQPS on port `amqp_addr`.
        {
            let tcp = TcpStream::connect(server.amqp_addr)
                .await
                .expect("connect AMQPS");
            let mut tls = connector
                .connect(ServerName::try_from("localhost").expect("san"), tcp)
                .await
                .expect("AMQPS TLS handshake");
            tls.write_all(&PROTOCOL_SASL)
                .await
                .expect("amqps sasl hdr");
            let mut hdr = [0u8; 8];
            tls.read_exact(&mut hdr).await.expect("amqps srv hdr");
            assert_eq!(hdr, PROTOCOL_SASL);
            let _mechs = read_amqp_frame(&mut tls).await;

            write_amqp_frame(
                &mut tls,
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
            let _outcome = read_amqp_frame(&mut tls).await;

            tls.write_all(&PROTOCOL_AMQP)
                .await
                .expect("amqps amqp hdr");
            tls.read_exact(&mut hdr).await.expect("amqps srv amqp hdr");
            assert_eq!(hdr, PROTOCOL_AMQP);

            write_amqp_frame(
                &mut tls,
                &Frame::amqp(
                    0,
                    Performative::Open(Open {
                        container_id: "amqps-client".to_owned(),
                        hostname: Some("localhost".to_owned()),
                        max_frame_size: 65_536,
                        channel_max: 64,
                        idle_timeout_ms: None,
                    })
                    .encode(),
                ),
            )
            .await;
            let _srv_open = read_amqp_frame(&mut tls).await;

            write_amqp_frame(
                &mut tls,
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
            let _srv_begin = read_amqp_frame(&mut tls).await;

            write_amqp_frame(
                &mut tls,
                &Frame::amqp(
                    0,
                    Performative::Attach(Attach {
                        name: "amqps-tx".to_owned(),
                        handle: 0,
                        role: Role::Sender,
                        snd_settle_mode: Some(0),
                        rcv_settle_mode: Some(0),
                        source: None,
                        target: Some(Terminus::with_address("tls-q")),
                        is_coordinator: false,
                        initial_delivery_count: Some(0),
                        max_message_size: None,
                        properties: vec![],
                    })
                    .encode(),
                ),
            )
            .await;
            let _srv_attach = read_amqp_frame(&mut tls).await;
            let _srv_flow = read_amqp_frame(&mut tls).await;

            let msg = data_msg("tls-1", b"secret-over-amqps");
            write_amqp_frame(
                &mut tls,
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
            let disp = read_amqp_frame(&mut tls).await;
            let Performative::Disposition(d) = Performative::decode(&disp.body).expect("disp")
            else {
                panic!("expected Disposition");
            };
            assert_eq!(d.state, Some(DeliveryState::Accepted));
        }

        // 3. Receive the AMQPS-sent message via HTTPS Data Plane REST (`DELETE /tls-q/messages/head`).
        {
            let tcp = TcpStream::connect(server.http_addr)
                .await
                .expect("connect HTTPS");
            let mut tls = connector
                .connect(ServerName::try_from("localhost").expect("san"), tcp)
                .await
                .expect("HTTPS TLS handshake");
            let req = format!(
                "DELETE /tls-q/messages/head HTTP/1.1\r\nHost: localhost:{}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                server.http_addr.port(),
            );
            tls.write_all(req.as_bytes()).await.expect("write HTTPS");
            let mut resp = String::new();
            tls.read_to_string(&mut resp).await.expect("read HTTPS");
            assert!(resp.starts_with("HTTP/1.1 200"), "unexpected HTTPS response: {resp}");
            assert!(resp.ends_with("secret-over-amqps"));
        }

        server.stop().await;
    })
    .expect("arty boot");
}

/// More than the shared listener keeps waiting at once.
const OTHER_CLIENTS: usize = 200;

#[test]
fn a_silent_tls_client_holds_up_nobody() {
    block_on_with(&BootOptions::new("azbus-tls-silent-test"), |_| async {
        let options = base_options(Some(azuniverse_tls::Settings::Generate), vec![]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let connector = build_client_tls(server.ca_certificate_pem.as_deref().expect("CA"));
        for addr in [server.http_addr, server.amqp_addr] {
            // Connects and never starts the handshake.
            let _silent = TcpStream::connect(addr).await.expect("silent client");
            let answered = async {
                let tcp = TcpStream::connect(addr).await.expect("connect");
                let name = ServerName::try_from("localhost").expect("name");
                let mut tls = connector.connect(name, tcp).await.expect("handshake");
                if addr == server.http_addr {
                    let request = format!(
                        "GET /missing/messages HTTP/1.1\r\nHost: localhost:{}\r\nConnection: close\r\n\r\n",
                        addr.port()
                    );
                    tls.write_all(request.as_bytes()).await.expect("request");
                    let mut reply = String::new();
                    tls.read_to_string(&mut reply).await.expect("reply");
                    assert!(reply.starts_with("HTTP/1.1 "), "{reply}");
                } else {
                    tls.write_all(&PROTOCOL_AMQP).await.expect("header");
                    let mut reply = [0; 8];
                    tls.read_exact(&mut reply).await.expect("reply");
                    assert_eq!(reply, PROTOCOL_AMQP);
                }
            };
            // One handshake at a time would take 10 seconds, the limit for a silent client.
            tokio::time::timeout(std::time::Duration::from_secs(5), answered)
                .await
                .expect("the second client had to wait");
        }
        server.stop().await;
    })
    .expect("arty boot");
}

#[test]
fn a_tls_websocket_outlives_many_other_connections() {
    block_on_with(&BootOptions::new("azbus-tls-long-ws-test"), |_| async {
        let queue = EntityName::parse("long").expect("queue");
        let options = base_options(Some(azuniverse_tls::Settings::Generate), vec![queue]);
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        let connector = build_client_tls(server.ca_certificate_pem.as_deref().expect("CA"));
        let connect = || async {
            let tcp = TcpStream::connect(server.http_addr).await.expect("connect");
            let name = ServerName::try_from("localhost").expect("name");
            connector.connect(name, tcp).await.expect("handshake")
        };
        let mut websocket = connect().await;
        upgrade(&mut websocket, server.http_addr).await;
        let mut batch = PROTOCOL_AMQP.to_vec();
        for performative in [
            Performative::Open(Open {
                container_id: "long".to_owned(),
                hostname: None,
                max_frame_size: 65_536,
                channel_max: 0,
                idle_timeout_ms: None,
            }),
            Performative::Begin(Begin {
                remote_channel: None,
                next_outgoing_id: 1,
                incoming_window: 2048,
                outgoing_window: 2048,
                handle_max: 8,
            }),
            attach("send", 0, Role::Sender, "long"),
        ] {
            batch.extend(amqp_bytes(&performative));
        }
        websocket
            .write_all(&encode_ws_client_binary(&batch))
            .await
            .expect("session");
        for id in 0..10 {
            for _ in 0..OTHER_CLIENTS / 10 {
                drop(connect().await);
                drop(TcpStream::connect(server.http_addr).await.expect("connect"));
            }
            let send = amqp_bytes(&Performative::Transfer(Transfer {
                handle: 0,
                delivery_id: Some(id),
                delivery_tag: Some(vec![1]),
                message_format: 0,
                settled: false,
                more: false,
                state: None,
                aborted: false,
                payload: data_msg("long", b"still here").encode(),
            }));
            websocket
                .write_all(&encode_ws_client_binary(&send))
                .await
                .expect("send");
        }
        let mut buffer = read_ws_server_binary(&mut websocket).await.split_off(8);
        let mut accepted = 0;
        while accepted < 10 {
            let frame = read_ws_amqp_frame(&mut websocket, &mut buffer).await;
            if let Performative::Disposition(done) =
                Performative::decode(&frame.body).expect("performative")
            {
                assert_eq!(done.state, Some(DeliveryState::Accepted));
                accepted += 1;
            }
        }
        server.stop().await;
    })
    .expect("arty boot");
}

/// Clients check the certificate with the real time, whatever the test clock says.
#[test]
fn a_test_clock_does_not_date_the_certificate() {
    block_on_with(&BootOptions::new("azbus-tls-clock"), |_| async {
        let folder = tempfile::tempdir().expect("folder");
        let mut options = base_options(Some(azuniverse_tls::Settings::Generate), vec![]);
        // Canonical, because the certificate folder must not be behind a link.
        options.runtime.location = Some(folder.path().canonicalize().expect("path"));
        let in_2040 = parse_instant("2040-01-01T00:00:00Z").expect("time");
        let clocks: [Arc<dyn Clock>; 2] =
            [Arc::new(TestClock::frozen(in_2040)), Arc::new(SystemClock)];
        for clock in clocks {
            let server = start_server(&options, clock).await.expect("start");
            let connector = build_client_tls(server.ca_certificate_pem.as_deref().expect("CA"));
            for address in [server.amqp_addr, server.http_addr] {
                let tcp = TcpStream::connect(address).await.expect("connect");
                let name = ServerName::try_from("localhost").expect("name");
                connector.connect(name, tcp).await.expect("handshake");
            }
            server.stop().await;
        }
    })
    .expect("arty boot");
}

#[test]
fn a_certificate_authority_with_the_wrong_date_is_named_with_the_remedy() {
    block_on_with(&BootOptions::new("azbus-tls-date"), |_| async {
        let folder = tempfile::tempdir().expect("folder");
        let folder = folder.path().canonicalize().expect("path");
        // As Azbus left it before 0.2.1 with a test clock.
        let in_2040 = parse_instant("2040-01-01T00:00:00Z").expect("time");
        azuniverse_tls::Settings::Generate
            .build(&folder, &[], in_2040)
            .expect("certificate");
        let mut options = base_options(Some(azuniverse_tls::Settings::Generate), vec![]);
        options.runtime.location = Some(folder.clone());

        let refused = start_server(&options, Arc::new(SystemClock)).await;
        let error = refused.err().expect("a wrong date").to_string();
        let file = folder.join("local-ca.pem");
        assert!(error.contains(file.to_str().expect("path")), "{error}");
        assert!(error.contains("Delete that file"), "{error}");

        std::fs::remove_file(file).expect("delete");
        let server = start_server(&options, Arc::new(SystemClock)).await;
        server.expect("start with a new one").stop().await;
    })
    .expect("arty boot");
}

#[cfg(unix)]
#[test]
fn a_data_directory_behind_a_link_is_refused_with_its_real_path() {
    let folder = tempfile::tempdir().expect("folder");
    let real = std::fs::canonicalize(folder.path())
        .expect("real path")
        .join("data");
    std::fs::create_dir(&real).expect("data");
    let link = folder.path().join("link");
    std::os::unix::fs::symlink(&real, &link).expect("link");
    let refused = azbus::tls::prepare_tls(
        &azuniverse_tls::Settings::Generate,
        Some(&link),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        std::time::SystemTime::now(),
    );
    let error = refused.err().expect("refused").to_string();
    for path in [&link, &real] {
        assert!(error.contains(path.to_str().expect("UTF-8")), "{error}");
    }
}
