//! What an operation leaves behind when it panics halfway.
//!
//! Every operation runs again and again on a fresh broker, with a panic at each point of each of
//! its store calls in turn. A panic between two calls changes nothing more in the store than one
//! right after the first.

use crate::amqp_conn::{BrokerState, serve_connection};
use crate::http_guard::HttpAccess;
use crate::http_server::{HttpState, handle_http_request};
use crate::panic_store::POINTS_PER_CALL;
use crate::store::BrokerStore;
use crate::wire::{
    EntityName, NewMessage, QueueConfig, ReceiveMode, SubQueue, SubscriptionConfig, TopicConfig,
    subscription_storage_path,
};
use axum::body::Body;
use axum::extract::State;
use axum::http::Request;
use azbus_amqp::{
    AmqpMessage, Attach, Begin, DeliveryState, Descriptor, Detach, Disposition, ErrorCondition,
    Flow, Frame, MessageBody, MessageProperties, Open, PROTOCOL_AMQP, Performative, Role,
    SERVICE_BUS_BATCH_MESSAGE_FORMAT, Terminus, TransactionCommand, Transfer, Value,
};
use azuniverse_clock::TestClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::exec;
use azuniverse_store::Location;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};

const LARGE: usize = 1_500_000;

/// Runs one connection or request as a guard would: a panic ends only that one.
async fn guarded<T>(work: impl Future<Output = T>) -> Option<T> {
    let mut work = Box::pin(work);
    let done = std::future::poll_fn(|cx| {
        match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(done)) => Poll::Ready(Some(done)),
            Err(_) => Poll::Ready(None),
        }
    })
    .await;
    drop(work);
    done
}

fn name(name: &str) -> EntityName {
    EntityName::parse(name).expect("name")
}

fn text(body: &str, session: Option<&str>) -> NewMessage {
    NewMessage {
        message_id: Some(body.to_owned()),
        session_id: session.map(str::to_owned),
        body: body.as_bytes().to_vec(),
        ..NewMessage::default()
    }
}

/// `orders` holds `a`, `b` and `c`. `by-session` holds one message of session `s`. `via` forwards
/// to the topic `news`, which has two subscriptions.
async fn broker() -> (BrokerState, TestClock) {
    let clock = TestClock::frozen(UNIX_EPOCH + Duration::from_secs(1_700_000_000));
    let store = BrokerStore::open(Location::Memory, Arc::new(clock.clone()), exec::spawner())
        .await
        .expect("store");
    let news = name("news");
    store
        .ensure_topic(TopicConfig::new(news.clone()))
        .await
        .expect("topic");
    for subscription in ["one", "two"] {
        store
            .ensure_subscription(
                SubscriptionConfig::new(news.clone(), name(subscription)),
                true,
            )
            .await
            .expect("subscription");
    }
    for queue in [
        QueueConfig::new(name("dead")),
        QueueConfig {
            requires_duplicate_detection: true,
            ..QueueConfig::new(name("once"))
        },
        QueueConfig {
            forward_dead_lettered_messages_to: Some(name("dead")),
            ..QueueConfig::new(name("orders"))
        },
        QueueConfig {
            forward_to: Some(news),
            ..QueueConfig::new(name("via"))
        },
        QueueConfig {
            requires_session: true,
            ..QueueConfig::new(name("by-session"))
        },
    ] {
        store.ensure_queue(queue).await.expect("queue");
    }
    let bodies = ["a", "b", "c"].map(|body| text(body, None)).to_vec();
    store.enqueue(name("orders"), bodies).await.expect("send");
    let one = vec![text("in-session", Some("s"))];
    store
        .enqueue(name("once"), vec![text("d", None)])
        .await
        .expect("send");
    store.enqueue(name("by-session"), one).await.expect("send");
    (BrokerState::new(store, "panics"), clock)
}

/// Everything in the store that clients can notice, except random tokens.
async fn contents(broker: &BrokerState) -> Vec<String> {
    select(
        broker,
        &[
            "SELECT 'message ' || entity_path || '/' || sub_queue || ' ' || sequence_number
                    || ' ' || COALESCE(message_id, '-') || ' ' || state || ' ' || delivery_count
                    || ' ' || COALESCE(dead_letter_reason, '') || ' ' || large_body_size
                 FROM messages ORDER BY entity_path, sub_queue, sequence_number",
            "SELECT 'session state ' || HEX(state_blob) FROM sessions
                 WHERE state_blob IS NOT NULL",
            "SELECT 'next ' || name || ' ' || next_sequence_number FROM queues ORDER BY name",
            "SELECT 'topic ' || name FROM topics ORDER BY name",
            "SELECT 'rule ' || topic || '/' || subscription || '/' || name FROM rules
                 ORDER BY topic, subscription, name",
            "SELECT 'next ' || entity_path || ' ' || next_sequence_number FROM subscriptions
                 ORDER BY entity_path",
            "SELECT 'seen ' || message_id FROM dedup_window",
            "SELECT 'size ' || entity_path || ' ' || bytes FROM entity_sizes WHERE bytes <> 0
                 ORDER BY entity_path",
        ],
    )
    .await
}

/// What only a running operation or an open connection may hold.
async fn held(broker: &BrokerState) -> Vec<String> {
    select(
        broker,
        &[
            "SELECT 'session lock ' || session_id FROM sessions WHERE locked_by IS NOT NULL",
            "SELECT 'unused body part of ' || id FROM large_bodies WHERE id NOT IN
         (SELECT large_body_id FROM messages WHERE large_body_id IS NOT NULL)",
        ],
    )
    .await
}

async fn select(broker: &BrokerState, queries: &'static [&'static str]) -> Vec<String> {
    let read = || {
        broker.store.store.read(move |tx| {
            let mut found = Vec::new();
            for query in queries {
                let mut statement = tx.prepare(query)?;
                let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
                for row in rows {
                    found.push(row?);
                }
            }
            Ok::<_, azuniverse_store::rusqlite::Error>(found)
        })
    };
    // In memory, SQLite refuses a read that would deadlock with a write.
    for _ in 0..100 {
        if let Ok(found) = read().await.expect("store") {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the store stays locked");
}

struct Client {
    io: DuplexStream,
    broker: BrokerState,
    point: usize,
    next_id: u32,
    /// The store when the operation began.
    before: Vec<String>,
}

impl Client {
    async fn write(&mut self, performative: Performative) {
        let wire = Frame::amqp(0, performative.encode())
            .encode()
            .expect("frame");
        // The connection may have ended already.
        let _ = self.io.write_all(&wire).await;
    }

    /// The next frame, or `None` once the connection has ended.
    async fn read(&mut self) -> Option<Performative> {
        let mut header = [0; 8];
        let read = self.io.read_exact(&mut header);
        tokio::time::timeout(Duration::from_secs(20), read)
            .await
            .expect("no reply")
            .ok()?;
        let size = Frame::validate_header_size(header, 262_144).expect("size");
        let mut body = vec![0; size - 8];
        self.io.read_exact(&mut body).await.ok()?;
        let frame = Frame::decode_parts(header, &body, 262_144).expect("frame");
        Some(Performative::decode(&frame.body).expect("performative"))
    }

    async fn open(&mut self) {
        self.open_with(None).await;
    }

    async fn open_with(&mut self, idle_timeout_ms: Option<u32>) {
        let _ = self.io.write_all(&PROTOCOL_AMQP).await;
        self.io.read_exact(&mut [0; 8]).await.expect("header");
        self.write(Performative::Open(Open {
            container_id: "client".to_owned(),
            hostname: None,
            max_frame_size: 262_144,
            channel_max: 8,
            idle_timeout_ms,
        }))
        .await;
        self.write(Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 1,
            incoming_window: 2048,
            outgoing_window: 2048,
            handle_max: 8,
        }))
        .await;
        self.read().await;
        self.read().await;
    }

    async fn attach(&mut self, handle: u32, role: Role, address: &str, settled: bool) {
        let name = format!("link-{handle}");
        self.attach_as(&name, "s", handle, role, address, settled)
            .await;
    }

    async fn attach_as(
        &mut self,
        name: &str,
        session: &str,
        handle: u32,
        role: Role,
        address: &str,
        settled: bool,
    ) {
        let mut end = Terminus::with_address(address);
        if address == "by-session" {
            end.filter = vec![(
                Value::Symbol("com.microsoft:session-filter".to_owned()),
                Value::String(session.to_owned()),
            )];
        }
        let (source, target) = match role {
            Role::Sender => (None, Some(end)),
            Role::Receiver => (Some(end), Some(Terminus::with_address("replies"))),
        };
        self.write(Performative::Attach(Attach {
            name: name.to_owned(),
            handle,
            role,
            snd_settle_mode: Some(u8::from(settled)),
            rcv_settle_mode: None,
            source,
            target,
            is_coordinator: address.is_empty(),
            initial_delivery_count: (role == Role::Sender).then_some(0),
            max_message_size: None,
            properties: Vec::new(),
        }))
        .await;
        self.read().await;
        if role == Role::Sender {
            self.read().await;
        }
    }

    async fn credit(&mut self, handle: u32, link_credit: u32) {
        self.write(Performative::Flow(Flow {
            next_incoming_id: Some(1),
            incoming_window: 2048,
            next_outgoing_id: 1,
            outgoing_window: 2048,
            handle: Some(handle),
            delivery_count: Some(0),
            link_credit: Some(link_credit),
            available: None,
            drain: false,
            echo: false,
        }))
        .await;
    }

    async fn send(
        &mut self,
        handle: u32,
        format: u32,
        payload: Vec<u8>,
        state: Option<DeliveryState>,
    ) {
        self.next_id += 1;
        self.write(Performative::Transfer(Transfer {
            handle,
            delivery_id: Some(self.next_id),
            delivery_tag: Some(self.next_id.to_be_bytes().to_vec()),
            message_format: format,
            settled: false,
            more: false,
            state,
            aborted: false,
            payload,
        }))
        .await;
    }

    async fn settle(&mut self, first: u32, last: u32, state: DeliveryState) {
        self.write(Performative::Disposition(Disposition {
            role: Role::Receiver,
            first,
            last: Some(last),
            settled: false,
            state: Some(state),
        }))
        .await;
        self.read().await;
    }

    /// From here on, the operation may panic.
    async fn arm(&mut self) {
        self.before = contents(&self.broker).await;
        self.broker.store.store.trigger.arm(self.point);
    }

    /// Opens a receiver on `address` and takes `count` messages.
    async fn take(&mut self, address: &str, count: u32) {
        self.attach(1, Role::Receiver, address, false).await;
        self.credit(1, count).await;
        for _ in 0..count {
            self.read().await;
        }
    }
}

fn deferred() -> DeliveryState {
    DeliveryState::Modified {
        delivery_failed: false,
        undeliverable_here: true,
        message_annotations: Vec::new(),
    }
}

fn plain(body: &str) -> Vec<u8> {
    AmqpMessage {
        properties: Some(MessageProperties {
            message_id: Some(Value::String(body.to_owned())),
            ..MessageProperties::default()
        }),
        body: MessageBody::Data(vec![body.as_bytes().to_vec()]),
        ..AmqpMessage::default()
    }
    .encode()
}

fn command(command: &TransactionCommand) -> Vec<u8> {
    AmqpMessage {
        body: MessageBody::Value(command.to_value()),
        ..AmqpMessage::default()
    }
    .encode()
}

fn request(operation: &str, entries: Vec<(&str, Value)>) -> Vec<u8> {
    let entries = entries
        .into_iter()
        .map(|(key, value)| (Value::String(key.to_owned()), value))
        .collect();
    AmqpMessage {
        properties: Some(MessageProperties {
            message_id: Some(Value::Ulong(1)),
            reply_to: Some("replies".to_owned()),
            ..MessageProperties::default()
        }),
        application_properties: vec![(
            "operation".to_owned(),
            Value::String(format!("com.microsoft:{operation}")),
        )],
        body: MessageBody::Value(Value::Map(entries)),
        ..AmqpMessage::default()
    }
    .encode()
}

const AMQP: &[&str] = &[
    "send",
    "send a batch",
    "send once",
    "send to a topic",
    "send through a forwarding queue",
    "receive",
    "receive and delete",
    "complete",
    "complete three",
    "abandon",
    "defer",
    "dead-letter",
    "dead-letter in place",
    "commit",
    "roll back",
    "schedule",
    "receive by number",
    "session",
    "detach a session",
    "session state",
];

async fn run_amqp(client: &mut Client, operation: &str) {
    client.open().await;
    match operation {
        "send" | "send once" | "send to a topic" | "send through a forwarding queue" => {
            let target = match operation {
                "send" => "orders",
                "send once" => "once",
                "send to a topic" => "news",
                _ => "via",
            };
            client.attach(0, Role::Sender, target, false).await;
            client.arm().await;
            client.send(0, 0, plain("new"), None).await;
            client.read().await;
        }
        "send a batch" => {
            client.attach(0, Role::Sender, "orders", false).await;
            let parts = ["x", "y", "z"].map(plain).to_vec();
            let batch = AmqpMessage {
                body: MessageBody::Data(parts),
                ..AmqpMessage::default()
            };
            client.arm().await;
            client
                .send(0, SERVICE_BUS_BATCH_MESSAGE_FORMAT, batch.encode(), None)
                .await;
            client.read().await;
        }
        "receive" | "receive and delete" => {
            client
                .attach(1, Role::Receiver, "orders", operation != "receive")
                .await;
            client.arm().await;
            client.credit(1, 2).await;
            client.read().await;
            client.read().await;
        }
        "complete"
        | "complete three"
        | "abandon"
        | "defer"
        | "dead-letter"
        | "dead-letter in place" => {
            let count = if operation == "complete three" { 3 } else { 1 };
            let address = if operation == "dead-letter in place" {
                "once"
            } else {
                "orders"
            };
            client.take(address, count).await;
            client.arm().await;
            let state = match operation {
                "abandon" => DeliveryState::Released,
                "defer" => deferred(),
                "dead-letter" | "dead-letter in place" => DeliveryState::Rejected {
                    error: Some(ErrorCondition::new("com.microsoft:dead-letter", "why")),
                },
                _ => DeliveryState::Accepted,
            };
            client.settle(1, count, state).await;
        }
        "commit" | "roll back" => {
            client.attach(0, Role::Sender, "news", false).await;
            client.attach(2, Role::Sender, "", false).await;
            client.take("orders", 1).await;
            client.arm().await;
            client
                .send(2, 0, command(&TransactionCommand::Declare), None)
                .await;
            let Some(Performative::Disposition(Disposition {
                state: Some(DeliveryState::Declared { txn_id }),
                ..
            })) = client.read().await
            else {
                return;
            };
            let within = |outcome| DeliveryState::Transactional {
                txn_id: txn_id.clone(),
                outcome,
            };
            client.send(0, 0, plain("new"), Some(within(None))).await;
            client.read().await;
            let done = within(Some(Box::new(DeliveryState::Accepted)));
            client.settle(1, 1, done).await;
            let fail = operation == "roll back";
            let discharge = TransactionCommand::Discharge {
                txn_id: txn_id.clone(),
                fail,
            };
            client.send(2, 0, command(&discharge), None).await;
            client.read().await;
        }
        "schedule" | "receive by number" | "session state" => {
            let entity = if operation == "session state" {
                "by-session"
            } else {
                "orders"
            };
            let address = format!("{entity}/$management");
            client.attach(0, Role::Sender, &address, false).await;
            client.attach(3, Role::Receiver, &address, false).await;
            client.credit(3, 5).await;
            if operation == "receive by number" {
                // Only a deferred message can be received by its number.
                client.take("orders", 1).await;
                client.settle(1, 1, deferred()).await;
            }
            client.arm().await;
            let payload = match operation {
                "schedule" => {
                    let message = AmqpMessage::decode(&plain("later")).expect("message");
                    let later = AmqpMessage {
                        message_annotations: vec![(
                            Value::Symbol("x-opt-scheduled-enqueue-time".to_owned()),
                            Value::Timestamp(1_800_000_000_000),
                        )],
                        ..message
                    };
                    let entry = (
                        Value::String("message".to_owned()),
                        Value::Binary(later.encode()),
                    );
                    let list = Value::List(vec![Value::Map(vec![entry])]);
                    request("schedule-message", vec![("messages", list)])
                }
                "receive by number" => request(
                    "receive-by-sequence-number",
                    vec![
                        ("sequence-numbers", Value::List(vec![Value::Long(1)])),
                        ("receiver-settle-mode", Value::Uint(1)),
                    ],
                ),
                _ => request(
                    "set-session-state",
                    vec![
                        ("session-id", Value::String("s".to_owned())),
                        ("session-state", Value::Binary(vec![7])),
                    ],
                ),
            };
            client.send(0, 0, payload, None).await;
            client.read().await;
            client.read().await;
        }
        "session" => {
            client.arm().await;
            client.attach(1, Role::Receiver, "by-session", false).await;
            client.credit(1, 1).await;
            client.read().await;
            client.settle(1, 1, DeliveryState::Accepted).await;
        }
        "detach a session" => {
            client.attach(1, Role::Receiver, "by-session", false).await;
            client.arm().await;
            client
                .write(Performative::Detach(Detach {
                    handle: 1,
                    closed: true,
                    error: None,
                }))
                .await;
            client.read().await;
        }
        other => panic!("unknown operation {other}"),
    }
}

/// Runs `operation` on a connection of its own. Returns the store before it, and whether the
/// panic happened.
async fn amqp(broker: &BrokerState, operation: &str, point: usize) -> (Vec<String>, bool) {
    let (io, server) = tokio::io::duplex(1 << 20);
    let mut client = Client {
        io,
        broker: broker.clone(),
        point,
        next_id: 0,
        before: Vec::new(),
    };
    let connection = guarded(serve_connection(server, broker.clone()));
    let script = async {
        run_amqp(&mut client, operation).await;
        let fired = client.broker.store.store.trigger.has_fired();
        client.broker.store.store.trigger.arm(0);
        drop(client.io);
        (client.before, fired)
    };
    tokio::join!(connection, script).1
}

/// A request to run after others that prepare it.
type Requests = &'static [(&'static str, &'static str, &'static str)];

const HTTP: &[(&str, Requests)] = &[
    ("send", &[("POST", "/orders/messages", "new")]),
    ("send to a topic", &[("POST", "/news/messages", "new")]),
    ("send a large one", &[("POST", "/orders/messages", "large")]),
    (
        "send a large one to a topic",
        &[("POST", "/news/messages", "large")],
    ),
    ("receive", &[("POST", "/orders/messages/head", "")]),
    (
        "receive and delete",
        &[("DELETE", "/orders/messages/head", "")],
    ),
    (
        "receive a large one",
        &[
            ("POST", "/dead/messages", "large"),
            ("POST", "/dead/messages/head", ""),
        ],
    ),
    (
        "receive and delete a large one",
        &[
            ("POST", "/dead/messages", "large"),
            ("DELETE", "/dead/messages/head", ""),
        ],
    ),
    ("create a queue", &[("PUT", "/new", "<QueueDescription/>")]),
    ("delete a queue", &[("DELETE", "/orders", "")]),
    ("create a topic", &[("PUT", "/new", "<TopicDescription/>")]),
    ("delete a topic", &[("DELETE", "/news", "")]),
    (
        "create a subscription",
        &[(
            "PUT",
            "/news/subscriptions/three",
            "<SubscriptionDescription/>",
        )],
    ),
    (
        "delete a subscription",
        &[("DELETE", "/news/subscriptions/one", "")],
    ),
    (
        "create a rule",
        &[(
            "PUT",
            "/news/subscriptions/one/rules/mine",
            "<RuleDescription><Filter><SqlExpression>1=1</SqlExpression></Filter></RuleDescription>",
        )],
    ),
    (
        "delete a rule",
        &[("DELETE", "/news/subscriptions/one/rules/$Default", "")],
    ),
];

fn state(broker: &BrokerState) -> HttpState {
    HttpState {
        store: broker.store.clone(),
        broker: broker.clone(),
        auth: None,
        faults: None,
        namespace_name: "panics".to_owned(),
        is_tls: false,
        access: HttpAccess::default(),
    }
}

async fn http(broker: &BrokerState, requests: Requests, point: usize) -> (Vec<String>, bool) {
    let state = state(broker);
    let mut before = Vec::new();
    for (index, (method, path, body)) in requests.iter().enumerate() {
        let body = match *body {
            "large" => vec![b'x'; LARGE],
            body => body.as_bytes().to_vec(),
        };
        let request = Request::builder()
            .method(*method)
            .uri(*path)
            .header("Host", "localhost")
            .header("BrokerProperties", r#"{"MessageId":"new"}"#)
            .body(Body::from(body))
            .expect("request");
        if index + 1 == requests.len() {
            before = contents(broker).await;
            broker.store.store.trigger.arm(point);
        }
        let answer = guarded(handle_http_request(State(state.clone()), request)).await;
        if point == usize::MAX {
            let status = answer.expect("no panic").status();
            assert!(status.is_success(), "{method} {path}: {status}");
        }
    }
    let fired = broker.store.store.trigger.has_fired();
    broker.store.store.trigger.arm(0);
    (before, fired)
}

async fn run(broker: &BrokerState, operation: &str, point: usize) -> (Vec<String>, bool) {
    match operation.strip_prefix("HTTP: ") {
        Some(operation) => {
            let (_, requests) = HTTP
                .iter()
                .find(|(name, _)| *name == operation)
                .expect("operation");
            http(broker, requests, point).await
        }
        None => amqp(broker, operation, point).await,
    }
}

/// Waits for clean-up that goes on after the operation, and returns what it leaves behind.
async fn left_behind(broker: &BrokerState) -> Vec<String> {
    for _ in 0..200 {
        if held(broker).await.is_empty() {
            return Vec::new();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    held(broker).await
}

fn messages(contents: &[String]) -> Vec<&String> {
    let is_message = |line: &&String| line.starts_with("message ");
    contents.iter().filter(is_message).collect()
}

/// These settle or take several messages, one after the other, or in several steps. Each message
/// must still be as before, as after, or locked for its receiver.
const IN_STEPS: &[&str] = &[
    "complete three",
    "session",
    "HTTP: receive and delete a large one",
];

fn is_whole(operation: &str, found: &[String], before: &[String], after: &[String]) -> bool {
    found == before
        || found == after
        || IN_STEPS.contains(&operation)
            && messages(found).iter().all(|line| {
                let locked = |line: &String| line.replace("active 0", "locked 1");
                before.contains(line)
                    || after.contains(line)
                    || before.iter().any(|earlier| locked(earlier) == **line)
            })
}

/// Once all locks have run out, receivers get each message exactly once.
async fn deliverable(broker: &BrokerState) -> Vec<String> {
    let mut got = Vec::new();
    for entity in [
        "by-session",
        "dead",
        "news/subscriptions/one",
        "news/subscriptions/two",
        "once",
        "orders",
    ] {
        for sub_queue in [SubQueue::DeadLetter, SubQueue::Main] {
            let taken = broker
                .store
                .receive(storage_name(entity), sub_queue, ReceiveMode::PeekLock, 100)
                .await;
            // A deleted entity has nothing to deliver.
            for message in taken.unwrap_or_default() {
                let id = message.message_id.expect("id");
                got.push(format!("{entity}/{} {id}", sub_queue.as_tag()));
            }
        }
    }
    got
}

fn storage_name(entity: &str) -> EntityName {
    match entity.split_once("/subscriptions/") {
        Some((topic, subscription)) => subscription_storage_path(&name(topic), &name(subscription)),
        None => name(entity),
    }
}

#[test]
fn a_panic_leaves_every_message_whole_and_nothing_held() {
    block_on_with(&BootOptions::new("azbus-panics"), |_| async {
        let mut faults = Vec::new();
        let http = HTTP.iter().map(|(name, _)| format!("HTTP: {name}"));
        for operation in AMQP.iter().map(|name| (*name).to_owned()).chain(http) {
            let (undisturbed, _) = broker().await;
            let (before, _) = run(&undisturbed, &operation, usize::MAX).await;
            let after = contents(&undisturbed).await;
            let changes_nothing = matches!(operation.as_str(), "roll back" | "detach a session");
            assert_eq!(before == after, changes_nothing, "{operation}");
            assert_eq!(left_behind(&undisturbed).await, [""; 0], "{operation}");

            for point in POINTS_PER_CALL.. {
                let (broker, clock) = broker().await;
                let (before, fired) = run(&broker, &operation, point).await;
                if !fired {
                    break;
                }
                let place = ["before", "inside", "after"][point % POINTS_PER_CALL];
                let place = format!(
                    "{operation}: {place} store call {}",
                    point / POINTS_PER_CALL
                );
                let held = left_behind(&broker).await;
                if !held.is_empty() {
                    faults.push(format!("{place}: still holds {held:?}"));
                }
                let found = contents(&broker).await;
                if !is_whole(&operation, &found, &before, &after) {
                    faults.push(format!("{place}: left {found:#?}"));
                }

                clock.advance(Duration::from_secs(600));
                let expected: Vec<String> = messages(&found)
                    .iter()
                    .filter(|line| !line.contains(" deferred ") && !line.contains(" scheduled "))
                    .map(|line| {
                        let mut words = line.split(' ').skip(1);
                        let place = words.next().unwrap_or_default();
                        format!("{place} {}", words.nth(1).unwrap_or_default())
                    })
                    .collect();
                let got = deliverable(&broker).await;
                if got != expected {
                    faults.push(format!("{place}: delivers {got:?} instead of {expected:?}"));
                }
                // The next client finds everything working.
                if operation != "HTTP: delete a topic" {
                    let earlier = contents(&broker).await;
                    amqp(&broker, "send to a topic", usize::MAX).await;
                    if contents(&broker).await == earlier {
                        faults.push(format!("{place}: a later send got lost"));
                    }
                }
            }
        }
        assert!(faults.is_empty(), "{} faults: {faults:#?}", faults.len());
    })
    .expect("boot");
}

/// Opens a connection to `broker` that no panic will hit.
async fn client(broker: &BrokerState) -> Client {
    let mut client = connect(broker);
    client.open().await;
    client
}

fn connect(broker: &BrokerState) -> Client {
    let (io, server) = tokio::io::duplex(1 << 20);
    drop(exec::spawn(serve_connection(server, broker.clone())));
    Client {
        io,
        broker: broker.clone(),
        point: 0,
        next_id: 0,
        before: Vec::new(),
    }
}

#[test]
fn a_receiver_is_refused_when_azbus_cannot_tell_whether_it_needs_a_session() {
    block_on_with(&BootOptions::new("azbus-session-check"), |_| async {
        let (broker, _) = broker().await;
        let mut client = client(&broker).await;
        // The first call finds the queue, and the second asks whether it requires sessions.
        broker.store.store.trigger.arm(2 * POINTS_PER_CALL + 1);
        client.attach(1, Role::Receiver, "by-session", false).await;
        assert!(broker.store.store.trigger.has_fired());
        let reply = client.read().await;
        assert!(
            matches!(
                &reply,
                Some(Performative::Detach(Detach { error: Some(_), .. }))
            ),
            "{reply:?}"
        );
    })
    .expect("boot");
}

#[test]
fn a_waiting_receiver_gets_a_message_whose_sender_panicked_after_storing_it() {
    block_on_with(&BootOptions::new("azbus-waiter"), |_| async {
        let (broker, _) = broker().await;
        let mut waiting = client(&broker).await;
        waiting.attach(1, Role::Receiver, "dead", false).await;
        waiting.credit(1, 1).await;
        // Until it has looked once and found nothing.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let sent = guarded(async {
            let one = vec![text("new", None)];
            broker.store.enqueue(name("dead"), one).await.expect("send");
            std::panic::resume_unwind(Box::new("expected"))
        });
        assert_eq!(sent.await, None::<()>);
        let got = waiting.read().await;
        assert!(matches!(got, Some(Performative::Transfer(_))), "{got:?}");
    })
    .expect("boot");
}

/// Without any panic: Azbus drops the request when the client closes the connection.
#[test]
fn a_client_that_leaves_during_a_large_send_leaves_nothing_behind() {
    block_on_with(&BootOptions::new("azbus-client-leaves"), |_| async {
        let (broker, _) = broker().await;
        let router = crate::http_server::build_http_router(state(&broker));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let shutdown = azuniverse_runtime::Shutdown::new();
        let serving = azuniverse_runtime::serve_arty(listener, router, shutdown.clone());
        let serving = exec::spawn(serving);

        const SIZE: usize = 4_000_000;
        let mut stopped = 0;
        for attempt in 0..40 {
            let mut client = tokio::net::TcpStream::connect(address)
                .await
                .expect("connect");
            let head = format!(
                "POST /orders/messages HTTP/1.1\r\nHost: {address}\r\nContent-Length: {SIZE}\r\n\r\n"
            );
            client.write_all(head.as_bytes()).await.expect("head");
            client.write_all(&vec![b'x'; SIZE]).await.expect("body");
            // Leaves at different moments while the message is being stored.
            tokio::time::sleep(Duration::from_millis(attempt % 10)).await;
            let before = messages(&contents(&broker).await).len();
            drop(client);
            tokio::time::sleep(Duration::from_millis(30)).await;
            stopped += usize::from(messages(&contents(&broker).await).len() == before);
        }
        println!("{stopped} of 40 sends may have stopped halfway");
        assert_eq!(left_behind(&broker).await, [""; 0]);
        shutdown.trigger();
        let _ = serving.await;
    })
    .expect("boot");
}

/// `by-session` with three messages of session `s`, of which the receiver takes the first two.
async fn half_done_session() -> (BrokerState, TestClock, Client) {
    let (broker, clock) = broker().await;
    let more = ["second", "third"]
        .map(|body| text(body, Some("s")))
        .to_vec();
    broker
        .store
        .enqueue(name("by-session"), more)
        .await
        .expect("send");
    let mut first = client(&broker).await;
    first.attach(1, Role::Receiver, "by-session", false).await;
    first.credit(1, 1).await;
    assert_eq!(first.message().await, ("in-session".to_owned(), 0));
    // The second lock runs out later than the first one and the session's.
    clock.advance(Duration::from_secs(30));
    first.credit(1, 2).await;
    assert_eq!(first.message().await, ("second".to_owned(), 0));
    (broker, clock, first)
}

impl Client {
    /// The id of the next message, and how often it was delivered before.
    async fn message(&mut self) -> (String, u32) {
        let reply = self.read().await;
        let Some(Performative::Transfer(transfer)) = reply else {
            panic!("expected a message, got {reply:?}");
        };
        let message = AmqpMessage::decode(&transfer.payload).expect("message");
        let id = message.properties.and_then(|p| p.message_id).expect("id");
        let count = message.header.map_or(0, |header| header.delivery_count);
        (id.as_str().expect("text").to_owned(), count)
    }

    /// Opens a receiver on `by-session` with this session filter, and returns the answer.
    async fn attach_with(&mut self, filter: Value) -> Option<Performative> {
        let mut source = Terminus::with_address("by-session");
        let name = Value::Symbol("com.microsoft:session-filter".to_owned());
        source.filter = vec![(name, filter)];
        self.write(Performative::Attach(Attach {
            name: "filtered".to_owned(),
            handle: 1,
            role: Role::Receiver,
            snd_settle_mode: Some(0),
            rcv_settle_mode: Some(1),
            source: Some(source),
            target: Some(Terminus::with_address("replies")),
            is_coordinator: false,
            initial_delivery_count: None,
            max_message_size: None,
            properties: Vec::new(),
        }))
        .await;
        self.read().await
    }

    /// Opens a receiver on `by-session` and takes everything.
    async fn whole_session(&mut self) -> [(String, u32); 3] {
        self.attach(1, Role::Receiver, "by-session", false).await;
        self.credit(1, 10).await;
        [
            self.message().await,
            self.message().await,
            self.message().await,
        ]
    }
}

fn in_order(delivered_before: [u32; 3]) -> [(String, u32); 3] {
    let [first, second, third] = delivered_before;
    [("in-session", first), ("second", second), ("third", third)]
        .map(|(id, count)| (id.to_owned(), count))
}

#[test]
fn the_next_receiver_of_a_closed_session_gets_every_message_in_order() {
    block_on_with(&BootOptions::new("azbus-session-order"), |_| async {
        for way in ["detach", "end", "disconnect"] {
            let (broker, _, mut first) = half_done_session().await;
            match way {
                "detach" => {
                    let (handle, closed) = (1, true);
                    let detach = Detach {
                        handle,
                        closed,
                        error: None,
                    };
                    first.write(Performative::Detach(detach)).await;
                    first.read().await;
                }
                "end" => {
                    first.write(Performative::End { error: None }).await;
                    first.read().await;
                }
                _ => {
                    drop(first);
                    assert_eq!(left_behind(&broker).await, [""; 0]);
                }
            }
            // Closing a session isn't a delivery.
            let got = client(&broker).await.whole_session().await;
            assert_eq!(got, in_order([0, 0, 0]), "{way}");
        }
    })
    .expect("boot");
}

#[test]
fn a_receiver_is_closed_when_it_loses_its_session() {
    block_on_with(&BootOptions::new("azbus-session-lost"), |_| async {
        for (asks_for_more, taken_over) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let (broker, clock, mut first) = half_done_session().await;
            if asks_for_more {
                // Three are left to take, but only one is there.
                first.credit(1, 5).await;
                assert_eq!(first.message().await, ("third".to_owned(), 0));
            }
            clock.advance(Duration::from_millis(29_999));
            let early = tokio::time::timeout(Duration::from_millis(600), first.read()).await;
            assert!(early.is_err(), "closed too early: {early:?}");

            clock.advance(Duration::from_millis(1));
            let mut second = client(&broker).await;
            if taken_over {
                second.attach(1, Role::Receiver, "by-session", false).await;
            }
            let reply = first.read().await;
            let Some(Performative::Detach(Detach {
                closed: true,
                error: Some(error),
                ..
            })) = reply
            else {
                panic!("expected to be closed, got {reply:?}");
            };
            assert_eq!(error.condition, "com.microsoft:session-lock-lost");
            // Too late: it isn't its session any longer.
            first.credit(1, 5).await;

            if !taken_over {
                assert_eq!(left_behind(&broker).await, [""; 0]);
                second.attach(1, Role::Receiver, "by-session", false).await;
            }
            second.credit(1, 10).await;
            let got = [
                second.message().await,
                second.message().await,
                second.message().await,
            ];
            // A lock that ran out counts as a delivery.
            let third = u32::from(asks_for_more);
            assert_eq!(got, in_order([1, 1, third]), "{asks_for_more} {taken_over}");
        }
    })
    .expect("boot");
}

#[test]
fn a_link_releases_only_its_own_session() {
    block_on_with(&BootOptions::new("azbus-session-exact"), |_| async {
        let (broker, _) = broker().await;
        let mut both = client(&broker).await;
        for (handle, session) in [(1, "s"), (2, "t")] {
            both.attach_as("same", session, handle, Role::Receiver, "by-session", false)
                .await;
        }
        let (handle, closed) = (1, true);
        let detach = Detach {
            handle,
            closed,
            error: None,
        };
        both.write(Performative::Detach(detach)).await;
        both.read().await;

        let take = |session: &str| {
            let owner = "another".to_owned();
            broker
                .store
                .acquire_session_lock(name("by-session"), Some(session.to_owned()), owner)
        };
        take("t").await.expect_err("its link is still open");
        take("s").await.expect("its link is closed");
    })
    .expect("boot");
}

#[test]
fn a_receiver_without_permission_does_not_lock_the_session() {
    use crate::auth::{AuthContext, AuthMode, AuthOptions};

    block_on_with(&BootOptions::new("azbus-session-permission"), |_| async {
        let (broker, clock) = broker().await;
        let options = AuthOptions {
            mode: AuthMode::Sas,
            ..AuthOptions::default()
        };
        let auth = AuthContext::build(&options, "http://127.0.0.1", true, Arc::new(clock));
        let broker = broker.with_auth(auth.expect("auth"));
        // It never presents a token.
        let mut stranger = client(&broker).await;
        stranger
            .attach(1, Role::Receiver, "by-session", false)
            .await;
        let reply = stranger.read().await;
        assert!(
            matches!(
                &reply,
                Some(Performative::Detach(Detach { error: Some(_), .. }))
            ),
            "{reply:?}"
        );
        assert_eq!(held(&broker).await, [""; 0]);
    })
    .expect("boot");
}

#[test]
fn a_client_that_asks_to_drain_always_gets_an_answer() {
    block_on_with(&BootOptions::new("azbus-drain"), |_| async {
        let (broker, _) = broker().await;
        let mut client = client(&broker).await;
        client.take("orders", 1).await;
        // The first request crossed the message on its way, and the second counts it.
        for (delivery_count, link_credit) in [(0, 1), (1, 0)] {
            client
                .write(Performative::Flow(Flow {
                    next_incoming_id: Some(1),
                    incoming_window: 2048,
                    next_outgoing_id: 1,
                    outgoing_window: 2048,
                    handle: Some(1),
                    delivery_count: Some(delivery_count),
                    link_credit: Some(link_credit),
                    available: None,
                    drain: true,
                    echo: false,
                }))
                .await;
            let reply = client.read().await;
            let Some(Performative::Flow(flow)) = reply else {
                panic!("expected a flow, got {reply:?}");
            };
            let answer = (flow.drain, flow.delivery_count, flow.link_credit);
            assert_eq!(answer, (true, Some(1), Some(0)));
        }
    })
    .expect("boot");
}

/// The Go SDK describes the filter and reads the session from the same place in the answer.
#[test]
fn a_session_filter_can_be_a_described_value() {
    let describe = |value| {
        let code = Descriptor::Code(0x0000_0013_7000_000C);
        Value::Described(Box::new(code), Box::new(value))
    };
    block_on_with(&BootOptions::new("azbus-session-filter"), |_| async move {
        for asked in [Value::String("s".to_owned()), Value::Null] {
            let (broker, _) = broker().await;
            let mut client = client(&broker).await;
            let filter = describe(asked);
            let Some(Performative::Attach(reply)) = client.attach_with(filter).await else {
                panic!("expected an attach");
            };
            let filter = reply.source.expect("not refused").filter;
            assert_eq!(filter[0].1, describe(Value::String("s".to_owned())));
            client.credit(1, 1).await;
            assert_eq!(client.message().await, ("in-session".to_owned(), 0));
        }
    })
    .expect("boot");
}

#[test]
fn a_refused_link_names_neither_source_nor_target() {
    block_on_with(&BootOptions::new("azbus-refused"), |_| async {
        let (broker, _) = broker().await;
        let mut client = client(&broker).await;
        // A number isn't a session.
        let Some(Performative::Attach(reply)) = client.attach_with(Value::Uint(1)).await else {
            panic!("expected an attach");
        };
        assert_eq!((reply.source, reply.target), (None, None));
        let reply = client.read().await;
        assert!(
            matches!(
                &reply,
                Some(Performative::Detach(Detach { error: Some(_), .. }))
            ),
            "{reply:?}"
        );
    })
    .expect("boot");
}

#[test]
fn a_quiet_connection_shows_that_it_is_alive() {
    block_on_with(&BootOptions::new("azbus-quiet"), |_| async {
        let (broker, _) = broker().await;
        let mut client = connect(&broker);
        client.open_with(Some(400)).await;
        for _ in 0..2 {
            let mut frame = [0; 8];
            let read = client.io.read_exact(&mut frame);
            tokio::time::timeout(Duration::from_secs(20), read)
                .await
                .expect("silence")
                .expect("still open");
            assert_eq!(frame, [0, 0, 0, 8, 2, 0, 0, 0]);
        }
    })
    .expect("boot");
}
