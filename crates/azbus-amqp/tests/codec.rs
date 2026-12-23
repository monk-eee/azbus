#![allow(clippy::expect_used)] // Test assertions may panic on unexpected codec failure.

use azbus_amqp::{
    AmqpError, AmqpMessage, Attach, Begin, CbsRequest, DeliveryState, Descriptor, Detach,
    Disposition, ErrorCondition, Flow, Frame, FrameType, MessageBody, MessageHeader,
    MessageProperties, Open, PROTOCOL_AMQP, PROTOCOL_SASL, Performative, ProtocolHeader, Role,
    SERVICE_BUS_BATCH_MESSAGE_FORMAT, SaslCode, SaslFrame, Terminus, TransactionCommand, Transfer,
    Value, decode_value, encode_value,
};

#[test]
fn protocol_headers_and_frames_roundtrip() {
    assert_eq!(
        ProtocolHeader::parse(PROTOCOL_AMQP),
        Ok(ProtocolHeader::Amqp)
    );
    assert_eq!(
        ProtocolHeader::parse(PROTOCOL_SASL),
        Ok(ProtocolHeader::Sasl)
    );
    assert!(ProtocolHeader::parse(*b"HTTP/1.1").is_err());

    let frame = Frame::amqp(3, vec![1, 2, 3, 4]);
    let wire = frame.encode().expect("encode frame");
    let hdr: [u8; 8] = wire[..8].try_into().expect("8-byte header");
    let decoded = Frame::decode_parts(hdr, &wire[8..], 65_536).expect("decode frame");
    assert_eq!(decoded, frame);
    assert_eq!(decoded.frame_type, FrameType::Amqp);
}

#[test]
fn sasl_mechanisms_init_and_outcome_roundtrip() {
    let mechs = SaslFrame::default_mechanisms();
    let decoded = SaslFrame::decode(&mechs.encode()).expect("decode mechs");
    assert_eq!(
        decoded,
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
    assert_eq!(SaslFrame::decode(&init.encode()).expect("init"), init);

    let ok = SaslFrame::Outcome { code: SaslCode::Ok };
    assert_eq!(SaslFrame::decode(&ok.encode()).expect("outcome"), ok);
}

#[test]
fn all_transport_performatives_roundtrip() {
    let samples = vec![
        Performative::Open(Open {
            container_id: "azbus-test".to_owned(),
            hostname: Some("127.0.0.1".to_owned()),
            max_frame_size: 65_536,
            channel_max: 64,
            idle_timeout_ms: Some(30_000),
        }),
        Performative::Begin(Begin {
            remote_channel: Some(0),
            next_outgoing_id: 1,
            incoming_window: 2048,
            outgoing_window: 2048,
            handle_max: 255,
        }),
        Performative::Attach(Attach {
            name: "sender-1".to_owned(),
            handle: 0,
            role: Role::Sender,
            snd_settle_mode: Some(2),
            rcv_settle_mode: Some(0),
            source: Some(Terminus::with_address("orders")),
            target: Some(Terminus::with_address("orders")),
            is_coordinator: false,
            initial_delivery_count: Some(0),
            max_message_size: Some(262_144),
            properties: Vec::new(),
        }),
        Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 2048,
            next_outgoing_id: 0,
            outgoing_window: 2048,
            handle: Some(0),
            delivery_count: Some(0),
            link_credit: Some(100),
            available: Some(0),
            drain: false,
            echo: false,
        }),
        Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: Some(1),
            delivery_tag: Some(vec![7u8; 16]),
            message_format: 0,
            settled: false,
            more: false,
            state: Some(DeliveryState::Transactional {
                txn_id: b"tx-1".to_vec(),
                outcome: Some(Box::new(DeliveryState::Accepted)),
            }),
            aborted: false,
            payload: b"payload".to_vec(),
        }),
        Performative::Disposition(Disposition {
            role: Role::Receiver,
            first: 1,
            last: Some(1),
            settled: true,
            state: Some(DeliveryState::Accepted),
        }),
        Performative::Detach(Detach {
            handle: 0,
            closed: true,
            error: Some(ErrorCondition::new("amqp:not-found", "missing queue")),
        }),
        Performative::End { error: None },
        Performative::Close { error: None },
    ];

    for perf in samples {
        let decoded = Performative::decode(&perf.encode()).expect("decode performative");
        assert_eq!(decoded, perf);
    }
}

#[test]
fn unpacks_service_bus_batch_messages_and_cbs_exchange() {
    let inner_a = AmqpMessage {
        properties: Some(MessageProperties {
            message_id: Some(Value::String("m-1".to_owned())),
            ..MessageProperties::default()
        }),
        body: MessageBody::Data(vec![b"hello".to_vec()]),
        ..AmqpMessage::default()
    };
    let inner_b = AmqpMessage {
        header: Some(MessageHeader {
            durable: Some(true),
            ttl_ms: Some(5000),
            ..MessageHeader::default()
        }),
        properties: Some(MessageProperties {
            message_id: Some(Value::String("m-2".to_owned())),
            ..MessageProperties::default()
        }),
        body: MessageBody::Data(vec![b"world".to_vec()]),
        ..AmqpMessage::default()
    };
    let batch = AmqpMessage {
        body: MessageBody::Data(vec![inner_a.encode(), inner_b.encode()]),
        ..AmqpMessage::default()
    };

    let unpacked =
        AmqpMessage::decode_transfer_payload(SERVICE_BUS_BATCH_MESSAGE_FORMAT, &batch.encode())
            .expect("unpack batch");
    assert_eq!(unpacked.len(), 2);
    assert_eq!(unpacked[0].body, MessageBody::Data(vec![b"hello".to_vec()]));
    assert_eq!(unpacked[1].body, MessageBody::Data(vec![b"world".to_vec()]));

    let cbs_msg = AmqpMessage {
        properties: Some(MessageProperties {
            message_id: Some(Value::Ulong(42)),
            reply_to: Some("cbs-reply-1".to_owned()),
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
                Value::String("sb://127.0.0.1:10040/orders".to_owned()),
            ),
        ],
        body: MessageBody::Value(Value::String("SharedAccessSignature ...".to_owned())),
        ..AmqpMessage::default()
    };
    let req = CbsRequest::from_message(&cbs_msg).expect("cbs request");
    assert_eq!(req.operation, "put-token");
    let resp_wire = req.response(200, "OK").encode();
    let resp = AmqpMessage::decode(&resp_wire).expect("cbs response");
    assert_eq!(
        resp.properties
            .as_ref()
            .and_then(|p| p.correlation_id.clone()),
        Some(Value::Ulong(42))
    );
    assert!(
        resp.application_properties
            .iter()
            .any(|(k, v)| k == "status-code" && *v == Value::Int(200))
    );
}

#[test]
fn rejects_deeply_nested_and_truncated_values() {
    let mut deeply_nested = Vec::new();
    for _ in 0..40 {
        deeply_nested.push(0x00); // described
        deeply_nested.push(0x44); // ulong 0
    }
    deeply_nested.push(0x40); // null
    assert_eq!(
        decode_value(&deeply_nested),
        Err(AmqpError::DepthLimitExceeded)
    );

    assert_eq!(decode_value(&[0xb0, 0x00, 0x01]), Err(AmqpError::Truncated));

    let mut buf = Vec::new();
    let val = Value::Described(
        Box::new(Descriptor::Name("com.microsoft:test".to_owned())),
        Box::new(Value::Map(vec![(
            Value::Symbol("k".to_owned()),
            Value::Timestamp(1_700_000_000_000),
        )])),
    );
    encode_value(&val, &mut buf);
    assert_eq!(decode_value(&buf).expect("roundtrip").0, val);

    let mut arr_buf = Vec::new();
    let seqs = Value::Array(vec![Value::Long(1), Value::Long(2), Value::Long(99)]);
    encode_value(&seqs, &mut arr_buf);
    assert_eq!(decode_value(&arr_buf).expect("long array").0, seqs);

    assert_eq!(
        TransactionCommand::from_value(&TransactionCommand::Declare.to_value()),
        Some(TransactionCommand::Declare)
    );
    let dis = TransactionCommand::Discharge {
        txn_id: b"txn-9".to_vec(),
        fail: true,
    };
    assert_eq!(TransactionCommand::from_value(&dis.to_value()), Some(dis));
}

/// The Python SDK reads all three fields of an error by position.
#[test]
fn an_error_always_has_its_three_fields() {
    let Value::Described(_, fields) = ErrorCondition::new("amqp:not-found", "gone").to_value()
    else {
        panic!("expected a described list");
    };
    assert_eq!(fields.as_list().map(<[Value]>::len), Some(3));
}

/// The Python SDK before 7.15.0 reads the fields of a frame by position, also empty ones.
#[test]
fn frames_have_all_their_fields() {
    let count = |performative: &Performative| {
        let (value, _) = decode_value(&performative.encode()).expect("value");
        let Value::Described(_, fields) = value else {
            panic!("expected a described list");
        };
        fields.as_list().map_or(0, <[Value]>::len)
    };
    let open = Performative::Open(Open {
        container_id: "azbus".to_owned(),
        hostname: None,
        max_frame_size: 65_536,
        channel_max: 255,
        idle_timeout_ms: None,
    });
    let begin = Performative::Begin(Begin {
        remote_channel: None,
        next_outgoing_id: 1,
        incoming_window: 1,
        outgoing_window: 1,
        handle_max: 1,
    });
    let attach = Performative::Attach(Attach {
        name: "link".to_owned(),
        handle: 0,
        role: Role::Sender,
        snd_settle_mode: None,
        rcv_settle_mode: None,
        source: None,
        target: None,
        is_coordinator: false,
        initial_delivery_count: None,
        max_message_size: None,
        properties: Vec::new(),
    });
    let transfer = Performative::Transfer(Transfer {
        handle: 0,
        delivery_id: None,
        delivery_tag: None,
        message_format: 0,
        settled: true,
        more: false,
        state: None,
        aborted: false,
        payload: Vec::new(),
    });
    assert_eq!(
        [&open, &begin, &attach, &transfer].map(count),
        [10, 8, 14, 11]
    );
}
