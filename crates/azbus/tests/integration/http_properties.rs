//! Message properties mean the same over HTTP (`BrokerProperties`) as over AMQP.

use crate::atompub_and_http::{HttpResp, http_call, test_server_options};
use crate::partial_frames::{attach, credit, frame, queue};
use azbus::wire::{BrokerMessage, SequenceNumber, SubQueue};
use azbus::{RunningServer, start_server};
use azbus_amqp::{
    AmqpMessage, Begin, DeliveryState, Frame, MessageBody, MessageHeader, MessageProperties, Open,
    PROTOCOL_AMQP, Performative, Role, Transfer, Value,
};
use azuniverse_clock::TestClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use serde_json::{Value as JsonValue, json};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// Tue, 14 Nov 2023 22:13:20 GMT.
const NOW_MS: i64 = 1_700_000_000_000;
const HOUR: Duration = Duration::from_secs(3_600);
const IN_AN_HOUR: &str = "Tue, 14 Nov 2023 23:13:20 GMT";

fn with_server<F: Future<Output = ()>>(
    name: &str,
    test: impl FnOnce(RunningServer, TestClock) -> F + Send,
) {
    block_on_with(&BootOptions::new(name), |_| async {
        let clock = TestClock::frozen(UNIX_EPOCH + Duration::from_millis(1_700_000_000_000));
        let mut options = test_server_options();
        options.initial_queues = vec![queue("orders")];
        let server = start_server(&options, Arc::new(clock.clone()))
            .await
            .expect("start");
        test(server, clock).await;
    })
    .expect("arty boot");
}

async fn send(server: &RunningServer, properties: &str) -> HttpResp {
    let headers = [
        ("BrokerProperties", properties),
        ("Content-Type", "text/plain"),
    ];
    http_call(
        server.http_addr,
        "POST",
        "/orders/messages",
        &headers,
        "hello",
    )
    .await
}

/// The status and `BrokerProperties` of a receive-and-delete.
async fn receive(server: &RunningServer, entity: &str) -> (u16, JsonValue) {
    let path = format!("/{entity}/messages/head");
    let got = http_call(server.http_addr, "DELETE", &path, &[], "").await;
    let properties = got
        .headers
        .get("brokerproperties")
        .map_or(JsonValue::Null, |raw| {
            serde_json::from_str(raw).expect("BrokerProperties")
        });
    (got.status, properties)
}

async fn stored(server: &RunningServer) -> Vec<BrokerMessage> {
    server
        .broker
        .store
        .peek(queue("orders"), SubQueue::Main, SequenceNumber(0), 10)
        .await
        .expect("peek")
}

struct Amqp(TcpStream);

impl Amqp {
    /// Opens a session with a sender (handle 0) and a receiver (handle 1) on `orders`.
    async fn connect(server: &RunningServer) -> Self {
        let mut client = Self(TcpStream::connect(server.amqp_addr).await.expect("connect"));
        client.0.write_all(&PROTOCOL_AMQP).await.expect("header");
        client.0.read_exact(&mut [0; 8]).await.expect("header");
        let open = Performative::Open(Open {
            container_id: "client".to_owned(),
            hostname: None,
            max_frame_size: 65_536,
            channel_max: 8,
            idle_timeout_ms: None,
        });
        let begin = Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 1,
            incoming_window: 2048,
            outgoing_window: 2048,
            handle_max: 8,
        });
        for (request, replies) in [
            (open, 1),
            (begin, 1),
            (attach(0, Role::Sender, "orders"), 2),
            (attach(1, Role::Receiver, "orders"), 1),
        ] {
            client.write(&request).await;
            for _ in 0..replies {
                client.read().await;
            }
        }
        client
    }

    async fn write(&mut self, performative: &Performative) {
        let wire = frame(performative);
        self.0.write_all(&wire).await.expect("write");
    }

    async fn read(&mut self) -> Performative {
        let reply = async {
            let mut header = [0; 8];
            self.0.read_exact(&mut header).await.expect("frame");
            let size = Frame::validate_header_size(header, 65_536).expect("size");
            let mut body = vec![0; size - 8];
            self.0.read_exact(&mut body).await.expect("body");
            let frame = Frame::decode_parts(header, &body, 65_536).expect("frame");
            Performative::decode(&frame.body).expect("performative")
        };
        tokio::time::timeout(Duration::from_secs(20), reply)
            .await
            .expect("Azbus sent nothing")
    }

    async fn send(&mut self, message: &AmqpMessage) {
        self.write(&Performative::Transfer(Transfer {
            handle: 0,
            delivery_id: Some(1),
            delivery_tag: Some(vec![1]),
            message_format: 0,
            settled: false,
            more: false,
            state: None,
            aborted: false,
            payload: message.encode(),
        }))
        .await;
        let reply = self.read().await;
        let Performative::Disposition(disposition) = reply else {
            panic!("expected the message to be accepted, got {reply:?}");
        };
        assert_eq!(disposition.state, Some(DeliveryState::Accepted));
    }

    async fn receive(&mut self) -> AmqpMessage {
        let reply = self.read().await;
        let Performative::Transfer(transfer) = reply else {
            panic!("expected a message, got {reply:?}");
        };
        AmqpMessage::decode(&transfer.payload).expect("message")
    }
}

fn annotation(name: &str, value: Value) -> (Value, Value) {
    (Value::Symbol(name.to_owned()), value)
}

/// The HTTP send in [`every_property_is_stored_as_over_amqp`], as an SDK writes it.
fn amqp_message() -> AmqpMessage {
    AmqpMessage {
        header: Some(MessageHeader {
            durable: None,
            priority: None,
            ttl_ms: Some(90_000),
            first_acquirer: None,
            delivery_count: 0,
        }),
        message_annotations: vec![
            annotation("x-opt-partition-key", Value::String("s1".to_owned())),
            annotation(
                "x-opt-scheduled-enqueue-time",
                Value::Timestamp(NOW_MS + 3_600_000),
            ),
        ],
        properties: Some(MessageProperties {
            message_id: Some(Value::String("m1".to_owned())),
            correlation_id: Some(Value::String("c1".to_owned())),
            group_id: Some("s1".to_owned()),
            subject: Some("created".to_owned()),
            to: Some("there".to_owned()),
            reply_to: Some("here".to_owned()),
            reply_to_group_id: Some("s2".to_owned()),
            content_type: Some("text/plain".to_owned()),
            ..MessageProperties::default()
        }),
        body: MessageBody::Data(vec![b"hello".to_vec()]),
        ..AmqpMessage::default()
    }
}

#[test]
fn every_property_is_stored_as_over_amqp_and_returned() {
    with_server("azbus-http-properties", |server, clock| async move {
        let sent = json!({
            "MessageId": "m1", "CorrelationId": "c1", "SessionId": "s1", "PartitionKey": "s1",
            "Label": "created", "To": "there", "ReplyTo": "here", "ReplyToSessionId": "s2",
            "TimeToLive": 90, "ScheduledEnqueueTimeUtc": IN_AN_HOUR,
        });
        assert_eq!(send(&server, &sent.to_string()).await.status, 201);
        Amqp::connect(&server).await.send(&amqp_message()).await;

        let mut both = stored(&server).await;
        assert_eq!(both.len(), 2);
        both[1].sequence_number = both[0].sequence_number;
        assert_eq!(both[0], both[1]);

        clock.advance(HOUR);
        let (status, got) = receive(&server, "orders").await;
        assert_eq!(status, 200);
        for (name, value) in sent.as_object().expect("object") {
            assert_eq!(&got[name], value, "{name}");
        }
        server.stop().await;
    });
}

#[test]
fn a_scheduled_message_waits_for_its_time_over_http_and_amqp() {
    with_server("azbus-scheduled", |server, clock| async move {
        let mut client = Amqp::connect(&server).await;
        client.send(&amqp_message()).await;
        let properties = format!(r#"{{"ScheduledEnqueueTimeUtc":"{IN_AN_HOUR}"}}"#);
        assert_eq!(send(&server, &properties).await.status, 201);

        clock.advance(HOUR - Duration::from_millis(1));
        assert_eq!(receive(&server, "orders").await.0, 204);
        // The receiver is already waiting when the time comes.
        client.write(&credit(1, 10)).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        clock.advance(Duration::from_millis(1));
        for _ in 0..2 {
            let message = client.receive().await;
            let at = annotation(
                "x-opt-scheduled-enqueue-time",
                Value::Timestamp(NOW_MS + 3_600_000),
            );
            assert!(message.message_annotations.contains(&at), "{message:?}");
        }
        server.stop().await;
    });
}

#[test]
fn a_topic_keeps_scheduled_messages_back_too() {
    with_server("azbus-scheduled-topic", |server, clock| async move {
        let http = server.http_addr;
        for (path, body) in [
            ("/news", "<TopicDescription/>"),
            ("/news/subscriptions/all", "<SubscriptionDescription/>"),
        ] {
            assert_eq!(http_call(http, "PUT", path, &[], body).await.status, 201);
        }
        let properties = format!(r#"{{"ScheduledEnqueueTimeUtc":"{IN_AN_HOUR}"}}"#);
        let headers = [("BrokerProperties", properties.as_str())];
        let sent = http_call(http, "POST", "/news/messages", &headers, "hello").await;
        assert_eq!(sent.status, 201);
        assert_eq!(receive(&server, "news/subscriptions/all").await.0, 204);
        clock.advance(HOUR);
        assert_eq!(receive(&server, "news/subscriptions/all").await.0, 200);
        server.stop().await;
    });
}

#[test]
fn a_time_that_has_passed_delivers_at_once() {
    with_server("azbus-scheduled-past", |server, _| async move {
        for time in [
            "Tue, 14 Nov 2023 22:13:20 GMT",
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "1994-11-06T08:49:37Z",
            "2023-11-15T00:13:20+02:00",
        ] {
            let properties = format!(r#"{{"ScheduledEnqueueTimeUtc":"{time}"}}"#);
            assert_eq!(send(&server, &properties).await.status, 201, "{time}");
            assert_eq!(receive(&server, "orders").await.0, 200, "{time}");
        }
        server.stop().await;
    });
}

#[test]
fn a_value_that_cannot_be_used_is_refused_by_name() {
    with_server("azbus-http-invalid", |server, _| async move {
        for (properties, named) in [
            (
                r#"{"ScheduledEnqueueTimeUtc":"tomorrow"}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            (
                r#"{"ScheduledEnqueueTimeUtc":""}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            (
                r#"{"ScheduledEnqueueTimeUtc":1700003600}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            // No time zone, a day that doesn't exist, and the wrong day of the week.
            (
                r#"{"ScheduledEnqueueTimeUtc":"2023-11-14T23:13:20"}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            (
                r#"{"ScheduledEnqueueTimeUtc":"Fri, 31 Nov 2023 08:00:00 GMT"}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            (
                r#"{"ScheduledEnqueueTimeUtc":"Mon, 14 Nov 2023 23:13:20 GMT"}"#,
                "ScheduledEnqueueTimeUtc",
            ),
            (r#"{"TimeToLive":0}"#, "TimeToLive"),
            (r#"{"TimeToLive":-1}"#, "TimeToLive"),
            (r#"{"TimeToLive":"90"}"#, "TimeToLive"),
            (r#"{"MessageId":7}"#, "MessageId"),
            (r#"{"SessionId":["s1"]}"#, "SessionId"),
            ("[]", "BrokerProperties"),
            ("MessageId=7", "BrokerProperties"),
        ] {
            let refused = send(&server, properties).await;
            assert_eq!(refused.status, 400, "{properties}: {}", refused.body);
            assert!(
                refused.body.contains(named),
                "{properties}: {}",
                refused.body
            );
        }
        let twice = [("BrokerProperties", "{}"), ("BrokerProperties", "{}")];
        let refused = http_call(server.http_addr, "POST", "/orders/messages", &twice, "").await;
        assert_eq!(refused.status, 400, "{}", refused.body);
        let batch = [("Content-Type", "application/vnd.microsoft.servicebus.json")];
        let body = r#"[{"Body":"one"},{"Body":"two"}]"#;
        let refused = http_call(server.http_addr, "POST", "/orders/messages", &batch, body).await;
        assert_eq!(refused.status, 400, "{}", refused.body);
        assert!(
            refused.body.contains("batches over HTTP"),
            "{}",
            refused.body
        );

        assert_eq!(stored(&server).await, []);
        server.stop().await;
    });
}

#[test]
fn a_received_header_can_be_sent_on() {
    with_server("azbus-http-forward", |server, _| async move {
        let past = r#"{"MessageId":"m1","ScheduledEnqueueTimeUtc":"Sun, 06 Nov 1994 08:49:37 GMT","TimeToLive":0.5,"To":null}"#;
        assert_eq!(send(&server, past).await.status, 201);
        let (_, first) = receive(&server, "orders").await;
        assert!(first["SequenceNumber"].is_i64(), "{first}");
        assert_eq!(first["TimeToLive"], 0.5);
        assert_eq!(send(&server, &first.to_string()).await.status, 201);
        let (status, second) = receive(&server, "orders").await;
        assert_eq!(status, 200);
        for name in ["MessageId", "ScheduledEnqueueTimeUtc", "TimeToLive"] {
            assert_eq!(first[name], second[name], "{name}");
        }
        server.stop().await;
    });
}

#[test]
fn after_the_clock_moves_back_everything_keeps_its_own_time() {
    with_server("azbus-clock-back", |server, clock| async move {
        let start = clock.now();
        let http = server.http_addr;
        let lock = async || http_call(http, "POST", "/orders/messages/head", &[], "").await;
        assert_eq!(send(&server, r#"{"TimeToLive":60}"#).await.status, 201);
        let scheduled = format!(r#"{{"MessageId":"m1","ScheduledEnqueueTimeUtc":"{IN_AN_HOUR}"}}"#);
        assert_eq!(send(&server, &scheduled).await.status, 201);
        clock.advance(HOUR);
        assert_eq!(lock().await.status, 201);
        assert_eq!(lock().await.status, 204, "the first message has expired");

        // What has happened stays: one message is gone, the other has arrived and is locked.
        clock.set(start);
        assert_eq!(lock().await.status, 204);
        clock.advance(HOUR);
        assert_eq!(lock().await.status, 204);
        // The lock runs out at the same time as before.
        clock.advance(Duration::from_secs(300));
        let locked = lock().await;
        assert_eq!(locked.status, 201);
        assert!(locked.headers["brokerproperties"].contains(r#""MessageId":"m1""#));

        // A lock can still be settled, and what hasn't happened yet waits for its time again.
        clock.set(start - HOUR);
        let (_, path) = locked.headers["location"]
            .split_once(&http.to_string())
            .expect("lock path");
        assert_eq!(http_call(http, "DELETE", path, &[], "").await.status, 200);
        assert_eq!(send(&server, &scheduled).await.status, 201);
        clock.advance(HOUR);
        assert_eq!(lock().await.status, 204);
        clock.advance(HOUR);
        assert_eq!(lock().await.status, 201);
        server.stop().await;
    });
}
