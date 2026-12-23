use azbus::amqp_conn::{BrokerState, serve_connection};
use azbus::store::BrokerStore;
use azbus::store_tx::StagedTxOp;
use azbus::wire::{
    EntityName, LockToken, NewMessage, QueueConfig, ReceiveMode, ServiceBusError, SubQueue,
};
use azbus_amqp::{
    AmqpMessage, Attach, Begin, DeliveryState, Disposition, Flow, Frame, MessageBody, Open,
    PROTOCOL_AMQP, Performative, Role, Terminus, TransactionCommand, Transfer,
};
use azuniverse_clock::{Clock, TestClock, parse_instant};
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

async fn send_frame(io: &mut DuplexStream, frame: &Frame) {
    io.write_all(&frame.encode().expect("encode"))
        .await
        .expect("write");
    io.flush().await.expect("flush");
}

async fn recv_frame(io: &mut DuplexStream) -> Frame {
    let mut hdr = [0u8; 8];
    io.read_exact(&mut hdr).await.expect("hdr");
    let total = Frame::validate_header_size(hdr, 262_144).expect("size");
    let mut body = vec![0u8; total - 8];
    io.read_exact(&mut body).await.expect("body");
    Frame::decode_parts(hdr, &body, 262_144).expect("decode")
}

#[test]
fn amqp_coordinator_commit_rollback_disconnect_and_atomic_abort() {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::frozen(
        parse_instant("2026-07-01T00:00:00Z").expect("instant"),
    ));
    block_on_with(&BootOptions::new("azbus-tx-test"), move |_| async move {
        let store = BrokerStore::open(Location::Memory, clock, exec::spawner())
            .await
            .expect("open store");
        let q_in = EntityName::parse("tx-in").expect("tx-in");
        let q_out = EntityName::parse("tx-out").expect("tx-out");
        store
            .ensure_queue(QueueConfig::new(q_in.clone()))
            .await
            .expect("ensure tx-in");
        store
            .ensure_queue(QueueConfig::new(q_out.clone()))
            .await
            .expect("ensure tx-out");

        // Pre-seed one message in `tx-in` to complete atomically with a send to `tx-out`.
        store
            .enqueue(
                q_in.clone(),
                vec![NewMessage {
                    message_id: Some("in-1".to_owned()),
                    body: b"seed".to_vec(),
                    ..NewMessage::default()
                }],
            )
            .await
            .expect("enqueue seed");

        // 1. Atomic store-level abort on MessageLockLost: neither staged send nor settlement persists.
        let abort_res = store
            .commit_transaction(vec![
                StagedTxOp::EnqueueQueue {
                    queue: q_out.clone(),
                    messages: vec![NewMessage {
                        body: b"must-rollback".to_vec(),
                        ..NewMessage::default()
                    }],
                },
                StagedTxOp::Complete {
                    queue: q_in.clone(),
                    sub_queue: SubQueue::Main,
                    lock_token: LockToken([9u8; 16]),
                },
            ])
            .await;
        assert!(matches!(
            abort_res,
            Err(ServiceBusError::MessageLockLost(_))
        ));
        assert!(
            store
                .receive(q_out.clone(), SubQueue::Main, ReceiveMode::PeekLock, 10)
                .await
                .expect("tx-out empty")
                .is_empty()
        );

        // 2. Full AMQP `$coordinator` session over duplex: Declare -> transactional send + complete -> Discharge(commit).
        let broker = BrokerState::new(store.clone(), "azbus-tx");
        let (mut client, server_io) = tokio::io::duplex(64 * 1024);
        let server_task = exec::spawn(async move { serve_connection(server_io, broker).await });

        client.write_all(&PROTOCOL_AMQP).await.expect("hdr");
        let mut hdr = [0u8; 8];
        client.read_exact(&mut hdr).await.expect("hdr reply");
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Open(Open {
                    container_id: "tx-client".to_owned(),
                    hostname: None,
                    max_frame_size: 65_536,
                    channel_max: 16,
                    idle_timeout_ms: None,
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Open
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Begin(Begin {
                    remote_channel: None,
                    next_outgoing_id: 1,
                    incoming_window: 2048,
                    outgoing_window: 2048,
                    handle_max: 64,
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Begin

        // Attach coordinator (handle 0), tx-out sender (handle 1), tx-in receiver (handle 2).
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "coord".to_owned(),
                    handle: 0,
                    role: Role::Sender,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: Some(Terminus::with_address("coord-src")),
                    target: None,
                    is_coordinator: true,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                    properties: Vec::new(),
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Attach
        let _ = recv_frame(&mut client).await; // Flow

        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "out-sender".to_owned(),
                    handle: 1,
                    role: Role::Sender,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(0),
                    source: Some(Terminus::with_address("out-src")),
                    target: Some(Terminus::with_address("tx-out")),
                    is_coordinator: false,
                    initial_delivery_count: Some(0),
                    max_message_size: None,
                    properties: Vec::new(),
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Attach
        let _ = recv_frame(&mut client).await; // Flow

        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Attach(Attach {
                    name: "in-recv".to_owned(),
                    handle: 2,
                    role: Role::Receiver,
                    snd_settle_mode: Some(0),
                    rcv_settle_mode: Some(1),
                    source: Some(Terminus::with_address("tx-in")),
                    target: Some(Terminus::with_address("in-dst")),
                    is_coordinator: false,
                    initial_delivery_count: None,
                    max_message_size: None,
                    properties: Vec::new(),
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Attach

        // Grant 1 credit on tx-in to receive `seed`.
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Flow(Flow {
                    next_incoming_id: Some(1),
                    incoming_window: 2048,
                    next_outgoing_id: 1,
                    outgoing_window: 2048,
                    handle: Some(2),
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
        let Performative::Transfer(in_tx) =
            Performative::decode(&recv_frame(&mut client).await.body).expect("in transfer")
        else {
            panic!("expected Transfer from tx-in");
        };
        let in_delivery_id = in_tx.delivery_id.expect("delivery_id");

        // Declare tx #1 (will ROLLBACK).
        let declare_payload = AmqpMessage {
            body: MessageBody::Value(TransactionCommand::Declare.to_value()),
            ..AmqpMessage::default()
        }
        .encode();
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(1),
                    delivery_tag: Some(vec![1]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: declare_payload.clone(),
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Disposition(Disposition {
            state: Some(DeliveryState::Declared { txn_id: tx1 }),
            ..
        }) = Performative::decode(&recv_frame(&mut client).await.body).expect("declared tx1")
        else {
            panic!("expected Declared for tx1");
        };

        // Stage a send to tx-out inside tx1, then Discharge(fail=true).
        let rolled_back_msg = AmqpMessage {
            body: MessageBody::Data(vec![b"rolled-back".to_vec()]),
            ..AmqpMessage::default()
        }
        .encode();
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 1,
                    delivery_id: Some(2),
                    delivery_tag: Some(vec![2]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: Some(DeliveryState::Transactional {
                        txn_id: tx1.clone(),
                        outcome: None,
                    }),
                    aborted: false,
                    payload: rolled_back_msg,
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Transactional(Accepted)

        let rollback_payload = AmqpMessage {
            body: MessageBody::Value(
                TransactionCommand::Discharge {
                    txn_id: tx1,
                    fail: true,
                }
                .to_value(),
            ),
            ..AmqpMessage::default()
        }
        .encode();
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(3),
                    delivery_tag: Some(vec![3]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: rollback_payload,
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Accepted
        assert!(
            store
                .receive(q_out.clone(), SubQueue::Main, ReceiveMode::PeekLock, 10)
                .await
                .expect("still empty after rollback")
                .is_empty()
        );

        // Declare tx #2: atomically Complete `tx-in` msg AND Send `committed` to `tx-out`, then Discharge(fail=false).
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(4),
                    delivery_tag: Some(vec![4]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: declare_payload,
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Disposition(Disposition {
            state: Some(DeliveryState::Declared { txn_id: tx2 }),
            ..
        }) = Performative::decode(&recv_frame(&mut client).await.body).expect("declared tx2")
        else {
            panic!("expected Declared for tx2");
        };

        // Transactional Complete on `tx-in` delivery.
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Disposition(Disposition {
                    role: Role::Receiver,
                    first: in_delivery_id,
                    last: Some(in_delivery_id),
                    settled: false,
                    state: Some(DeliveryState::Transactional {
                        txn_id: tx2.clone(),
                        outcome: Some(Box::new(DeliveryState::Accepted)),
                    }),
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Transactional(Accepted)

        // Transactional Send to `tx-out`.
        let committed_msg = AmqpMessage {
            body: MessageBody::Data(vec![b"committed".to_vec()]),
            ..AmqpMessage::default()
        }
        .encode();
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 1,
                    delivery_id: Some(5),
                    delivery_tag: Some(vec![5]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: Some(DeliveryState::Transactional {
                        txn_id: tx2.clone(),
                        outcome: None,
                    }),
                    aborted: false,
                    payload: committed_msg,
                })
                .encode(),
            ),
        )
        .await;
        let _ = recv_frame(&mut client).await; // Transactional(Accepted)

        // Discharge(fail=false) -> atomic commit!
        let commit_payload = AmqpMessage {
            body: MessageBody::Value(
                TransactionCommand::Discharge {
                    txn_id: tx2,
                    fail: false,
                }
                .to_value(),
            ),
            ..AmqpMessage::default()
        }
        .encode();
        send_frame(
            &mut client,
            &Frame::amqp(
                0,
                Performative::Transfer(Transfer {
                    handle: 0,
                    delivery_id: Some(6),
                    delivery_tag: Some(vec![6]),
                    message_format: 0,
                    settled: false,
                    more: false,
                    state: None,
                    aborted: false,
                    payload: commit_payload,
                })
                .encode(),
            ),
        )
        .await;
        let Performative::Disposition(commit_disp) =
            Performative::decode(&recv_frame(&mut client).await.body).expect("commit disp")
        else {
            panic!("expected commit Disposition");
        };
        assert_eq!(commit_disp.state, Some(DeliveryState::Accepted));

        drop(client);
        let _ = server_task.await;

        // Verify `tx-in` is now empty and `tx-out` has `committed`!
        let out_msgs = store
            .receive(q_out, SubQueue::Main, ReceiveMode::ReceiveAndDelete, 10)
            .await
            .expect("recv tx-out");
        assert_eq!(out_msgs.len(), 1);
        assert_eq!(out_msgs[0].body, b"committed");
        assert!(
            store
                .peek(q_in, SubQueue::Main, azbus::wire::SequenceNumber(0), 10)
                .await
                .expect("peek tx-in")
                .is_empty()
        );
    })
    .expect("arty block_on");
}
