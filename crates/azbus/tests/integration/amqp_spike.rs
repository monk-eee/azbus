use azbus::amqp_convert::amqp_to_new_message;
use azbus::wire::EntityName;
use azbus::{ServerOptions, start_server};
use azbus_amqp::{
    AmqpMessage, Attach, Begin, DeliveryState, Disposition, ErrorCondition, Flow, Frame,
    MessageBody, MessageProperties, Open, PROTOCOL_AMQP, PROTOCOL_SASL, Performative,
    ProtocolHeader, Role, SERVICE_BUS_BATCH_MESSAGE_FORMAT, SaslCode, SaslFrame, Terminus,
    Transfer, Value,
};
use azuniverse_clock::{Clock, SystemClock};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{RuntimeArgs, RuntimeDefaults, admin_get, exec};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

async fn read_frame(stream: &mut TcpStream) -> Frame {
    let mut header = [0u8; 8];
    stream.read_exact(&mut header).await.expect("frame header");
    let size = Frame::validate_header_size(header, 262_144).expect("valid frame size");
    let mut payload = vec![0u8; size - 8];
    stream.read_exact(&mut payload).await.expect("frame body");
    Frame::decode_parts(header, &payload, 262_144).expect("decode frame")
}

async fn write_frame(stream: &mut TcpStream, frame: &Frame) {
    let bytes = frame.encode().expect("encode frame");
    stream.write_all(&bytes).await.expect("write frame");
    stream.flush().await.expect("flush frame");
}

#[test]
fn amqp_sasl_mssbcbs_cbs_and_queue_roundtrip_on_arty() {
    let boot = BootOptions::new("azbus");
    block_on_with(&boot, |_| async {
        // Prove execution runs on an `arty` async worker thread (ADR-0004).
        let worker_name = exec::spawn_balanced(async {
            std::thread::current().name().unwrap_or_default().to_owned()
        })
        .await
        .expect("spawn_balanced");
        assert!(
            worker_name.starts_with("azbus-async-"),
            "expected arty worker thread, got `{worker_name}`"
        );

        let runtime = RuntimeArgs {
            admin_port: Some(0),
            in_memory: Some(true),
            ..RuntimeArgs::default()
        }
        .resolve(&RuntimeDefaults {
            product: "azbus",
            admin_port: 0,
            location: PathBuf::from("./data"),
        })
        .expect("resolve runtime");

        let options = ServerOptions {
            runtime,
            amqp_port: 0,
            http_port: 0,
            initial_queues: vec![EntityName::parse("orders").expect("orders")],
            record_dir: None,
            record_sdk: None,
            tls: None,
            auth: azbus::auth::AuthOptions::default(),
            http_access: azbus::http_guard::HttpAccess::default(),
            admin_access: azuniverse_runtime::AdminAccess::new(),
            import_ms_config: None,
            events_endpoint: None,
            host_registration: None,
            shutdown_on_stdin_eof: false,
            max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
        };
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let server = start_server(&options, clock).await.expect("start server");

        // Verify Azuniverse admin `/healthz`.
        let admin_url = format!("http://{}", server.admin_addr);
        let health = exec::spawn_blocking(move || admin_get(&admin_url, "/healthz"))
            .await
            .expect("blocking join")
            .expect("admin /healthz");
        assert_eq!(health.status, 200);

        // 1. Connect over TCP and negotiate SASL MSSBCBS.
        let mut client = TcpStream::connect(server.amqp_addr)
            .await
            .expect("tcp connect");
        client
            .write_all(&PROTOCOL_SASL)
            .await
            .expect("write sasl hdr");
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.expect("read sasl hdr");
        assert_eq!(ProtocolHeader::parse(hdr), Ok(ProtocolHeader::Sasl));

        let mechs = SaslFrame::decode(&read_frame(&mut client).await.body).expect("mechs");
        assert_eq!(
            mechs,
            SaslFrame::Mechanisms(vec![
                "MSSBCBS".to_owned(),
                "PLAIN".to_owned(),
                "ANONYMOUS".to_owned(),
            ])
        );

        let init = SaslFrame::Init {
            mechanism: "MSSBCBS".to_owned(),
            initial_response: Some(Vec::new()),
            hostname: Some("127.0.0.1".to_owned()),
        };
        write_frame(&mut client, &Frame::sasl(init.encode())).await;
        let outcome = SaslFrame::decode(&read_frame(&mut client).await.body).expect("outcome");
        assert_eq!(outcome, SaslFrame::Outcome { code: SaslCode::Ok });

        // 2. Negotiate AMQP 1.0 + Open + Begin.
        client
            .write_all(&PROTOCOL_AMQP)
            .await
            .expect("write amqp hdr");
        client.read_exact(&mut hdr).await.expect("read amqp hdr");
        assert_eq!(ProtocolHeader::parse(hdr), Ok(ProtocolHeader::Amqp));

        let open = Performative::Open(Open {
            container_id: "sdk-client".to_owned(),
            hostname: Some("127.0.0.1".to_owned()),
            max_frame_size: 65_536,
            channel_max: 64,
            idle_timeout_ms: None,
        });
        write_frame(&mut client, &Frame::amqp(0, open.encode())).await;
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("open reply"),
            Performative::Open(_)
        ));

        let begin = Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 1,
            incoming_window: 2048,
            outgoing_window: 2048,
            handle_max: 64,
        });
        write_frame(&mut client, &Frame::amqp(0, begin.encode())).await;
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("begin reply"),
            Performative::Begin(_)
        ));

        // 3. `$cbs` put-token exchange.
        let cbs_send_attach = Performative::Attach(Attach {
            name: "cbs-sender".to_owned(),
            handle: 0,
            role: Role::Sender,
            snd_settle_mode: Some(0),
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("cbs-client")),
            target: Some(Terminus::with_address("$cbs")),
            is_coordinator: false,
            initial_delivery_count: Some(0),
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, cbs_send_attach.encode())).await;
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("cbs attach"),
            Performative::Attach(_)
        ));
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("cbs flow"),
            Performative::Flow(_)
        ));

        let cbs_recv_attach = Performative::Attach(Attach {
            name: "cbs-receiver".to_owned(),
            handle: 1,
            role: Role::Receiver,
            snd_settle_mode: Some(1),
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("$cbs")),
            target: Some(Terminus::with_address("cbs-reply-0")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, cbs_recv_attach.encode())).await;
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("cbs recv attach"),
            Performative::Attach(_)
        ));
        let cbs_flow = Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 2048,
            next_outgoing_id: 1,
            outgoing_window: 2048,
            handle: Some(1),
            delivery_count: Some(0),
            link_credit: Some(10),
            available: None,
            drain: false,
            echo: false,
        });
        write_frame(&mut client, &Frame::amqp(0, cbs_flow.encode())).await;

        let put_token = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::Ulong(1)),
                reply_to: Some("cbs-reply-0".to_owned()),
                ..MessageProperties::default()
            }),
            application_properties: vec![
                (
                    "operation".to_owned(),
                    Value::String("put-token".to_owned()),
                ),
                (
                    "type".to_owned(),
                    Value::String("servicebus.windows.net:sastoken".to_owned()),
                ),
                (
                    "name".to_owned(),
                    Value::String("sb://127.0.0.1/orders".to_owned()),
                ),
            ],
            body: MessageBody::Value(Value::String("SharedAccessSignature fake".to_owned())),
            ..AmqpMessage::default()
        };
        let cbs_tx = Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: Some(1),
            delivery_tag: Some(vec![1]),
            message_format: 0,
            settled: false,
            more: false,
            state: None,
            aborted: false,
            payload: put_token.encode(),
        });
        write_frame(&mut client, &Frame::amqp(0, cbs_tx.encode())).await;
        assert!(matches!(
            Performative::decode(&read_frame(&mut client).await.body).expect("cbs disp"),
            Performative::Disposition(_)
        ));
        let Performative::Transfer(cbs_resp_tx) =
            Performative::decode(&read_frame(&mut client).await.body).expect("cbs reply")
        else {
            panic!("expected CBS response Transfer");
        };
        let cbs_resp = AmqpMessage::decode(&cbs_resp_tx.payload).expect("decode cbs resp");
        assert!(
            cbs_resp
                .application_properties
                .iter()
                .any(|(k, v)| k == "status-code" && *v == Value::Int(200))
        );

        // 4. Send one single message + one 2-message Service Bus batch (0x80013700) to `orders`.
        let q_send_attach = Performative::Attach(Attach {
            name: "orders-sender".to_owned(),
            handle: 2,
            role: Role::Sender,
            snd_settle_mode: Some(0),
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("client-sender")),
            target: Some(Terminus::with_address("orders")),
            is_coordinator: false,
            initial_delivery_count: Some(0),
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, q_send_attach.encode())).await;
        let _ = read_frame(&mut client).await; // Attach
        let _ = read_frame(&mut client).await; // Flow

        let msg1 = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::String("order-1".to_owned())),
                ..MessageProperties::default()
            }),
            body: MessageBody::Data(vec![b"alpha".to_vec()]),
            ..AmqpMessage::default()
        };
        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 2,
                    delivery_id: Some(2),
                    delivery_tag: Some(vec![2]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: msg1.encode(),
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Disposition(d1) =
            Performative::decode(&read_frame(&mut client).await.body).expect("disp 1")
        else {
            panic!("expected Disposition");
        };
        assert_eq!(d1.state, Some(DeliveryState::Accepted));

        let msg2 = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::String("order-2".to_owned())),
                ..MessageProperties::default()
            }),
            body: MessageBody::Data(vec![b"beta".to_vec()]),
            ..AmqpMessage::default()
        };
        let msg3 = AmqpMessage {
            properties: Some(MessageProperties {
                message_id: Some(Value::String("order-3".to_owned())),
                ..MessageProperties::default()
            }),
            body: MessageBody::Data(vec![b"gamma".to_vec()]),
            ..AmqpMessage::default()
        };
        let batch = AmqpMessage {
            body: MessageBody::Data(vec![msg2.encode(), msg3.encode()]),
            ..AmqpMessage::default()
        };
        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 2,
                    delivery_id: Some(3),
                    delivery_tag: Some(vec![3]),
                    message_format: SERVICE_BUS_BATCH_MESSAGE_FORMAT,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: batch.encode(),
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Disposition(d2) =
            Performative::decode(&read_frame(&mut client).await.body).expect("disp 2")
        else {
            panic!("expected Disposition");
        };
        assert_eq!(d2.state, Some(DeliveryState::Accepted));

        // 5. Attach PeekLock receiver on `orders`, receive 3 messages, complete 1st, DLQ 2nd, abandon 3rd.
        let q_recv_attach = Performative::Attach(Attach {
            name: "orders-receiver".to_owned(),
            handle: 3,
            role: Role::Receiver,
            snd_settle_mode: Some(0),
            rcv_settle_mode: Some(1),
            source: Some(Terminus::with_address("orders")),
            target: Some(Terminus::with_address("client-recv")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, q_recv_attach.encode())).await;
        let _ = read_frame(&mut client).await; // Attach

        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Flow(Flow {
                    next_incoming_id: Some(2),
                    incoming_window: 2048,
                    next_outgoing_id: 4,
                    outgoing_window: 2048,
                    handle: Some(3),
                    delivery_count: Some(0),
                    link_credit: Some(3),
                    available: None,
                    drain: false,
                    echo: false,
                })
                .encode(),
            ),
        )
        .await;

        let mut deliveries = Vec::new();
        for _ in 0..3 {
            let Performative::Transfer(tx) =
                Performative::decode(&read_frame(&mut client).await.body).expect("queue transfer")
            else {
                panic!("expected Transfer");
            };
            assert_eq!(tx.delivery_tag.as_ref().map(Vec::len), Some(16));
            let m = AmqpMessage::decode(&tx.payload).expect("decode message");
            deliveries.push((
                tx.delivery_id.expect("delivery_id"),
                amqp_to_new_message(m.clone()),
            ));
        }
        assert_eq!(deliveries[0].1.body, b"alpha");
        assert_eq!(deliveries[1].1.body, b"beta");
        assert_eq!(deliveries[2].1.body, b"gamma");

        // Complete 1st, dead-letter 2nd.
        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: deliveries[0].0,
                    last: Some(deliveries[0].0),
                    settled: true,
                    state: Some(DeliveryState::Accepted),
                })
                .encode(),
            ),
        )
        .await;
        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: deliveries[1].0,
                    last: Some(deliveries[1].0),
                    settled: true,
                    state: Some(DeliveryState::Rejected {
                        error: Some(ErrorCondition {
                            condition: "com.microsoft:dead-letter".to_owned(),
                            description: Some("bad order".to_owned()),
                            info: vec![(
                                Value::Symbol("DeadLetterReason".to_owned()),
                                Value::String("PoisonPayload".to_owned()),
                            )],
                        }),
                    }),
                })
                .encode(),
            ),
        )
        .await;

        // 6. Verify nonexistent queue returns Attach(null) + Detach(amqp:not-found).
        let missing_attach = Performative::Attach(Attach {
            name: "missing".to_owned(),
            handle: 4,
            role: Role::Receiver,
            snd_settle_mode: Some(0),
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("does-not-exist")),
            target: Some(Terminus::with_address("client-missing")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, missing_attach.encode())).await;
        let _ = read_frame(&mut client).await; // Attach(source: None)
        let Performative::Detach(det) =
            Performative::decode(&read_frame(&mut client).await.body).expect("detach not-found")
        else {
            panic!("expected Detach");
        };
        assert_eq!(
            det.error.as_ref().map(|e| e.condition.as_str()),
            Some("amqp:not-found")
        );

        // 7. Receive dead-lettered message 2 from `orders/$deadletterqueue`.
        let dlq_attach = Performative::Attach(Attach {
            name: "dlq-receiver".to_owned(),
            handle: 5,
            role: Role::Receiver,
            snd_settle_mode: Some(1), // ReceiveAndDelete
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("orders/$deadletterqueue")),
            target: Some(Terminus::with_address("client-dlq")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        });
        write_frame(&mut client, &Frame::amqp(0, dlq_attach.encode())).await;
        let _ = read_frame(&mut client).await; // Attach
        write_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Flow(Flow {
                    next_incoming_id: Some(5),
                    incoming_window: 2048,
                    next_outgoing_id: 4,
                    outgoing_window: 2048,
                    handle: Some(5),
                    delivery_count: Some(0),
                    link_credit: Some(1),
                    available: None,
                    drain: false,
                    echo: false,
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Transfer(dlq_tx) =
            Performative::decode(&read_frame(&mut client).await.body).expect("dlq transfer")
        else {
            panic!("expected DLQ Transfer");
        };
        let dlq_msg = AmqpMessage::decode(&dlq_tx.payload).expect("decode dlq msg");
        assert_eq!(amqp_to_new_message(dlq_msg.clone()).body, b"beta");
        assert!(dlq_msg.application_properties.iter().any(
            |(k, v)| k == "DeadLetterReason" && *v == Value::String("PoisonPayload".to_owned())
        ));

        // Close cleanly.
        write_frame(
            &mut client,
            &Frame::amqp(0, Performative::Close { error: None }.encode()),
        )
        .await;
        let _ = read_frame(&mut client).await;

        server.stop().await;
    })
    .expect("arty block_on");
}
