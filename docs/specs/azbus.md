# Azbus — Product and Technical Specification

**Goal: Full Azure Service Bus local emulation (AMQP 1.0 data plane, `$management` operations, AtomPub Administration REST, SQL-92 filters/actions, sessions, transactions, and dual SAS/Entra ID authentication) in a single native Rust binary built on [Azuniverse](https://github.com/monk-eee/azuniverse).**

**Repository:** `monk-eee/azbus`
**License:** `MIT OR Apache-2.0`
**Status:** Implemented. All five phases in section 4 shipped in `v0.1.0`, except the container image, first published in `v0.1.4`. The [changelog](../../CHANGELOG.md) lists later releases.

> Personal open-source project. Not affiliated with, endorsed by, or supported by Microsoft. "Azure" and "Azure Service Bus" are used only to describe wire compatibility. **Never put production secrets, real SAS keys, or sensitive customer payloads into Azbus.** Payloads are stored unencrypted in local SQLite for testing.

---

## 1. Product definition

Azbus is an open-source, single-binary Rust implementation of Azure Service Bus for local development, CI pipelines, integration testing, and deterministic time/fault testing.

Applications keep their official Azure Service Bus SDKs (.NET `Azure.Messaging.ServiceBus`, Python `azure-servicebus`, JavaScript/TypeScript `@azure/service-bus`, Java `azure-messaging-servicebus`, and Go `azservicebus`) and point their connection string or credential at Azbus.

Azbus builds on `azuniverse-*` platform crates, pinned to exact versions in the workspace [Cargo.toml](../../Cargo.toml), for CLI plumbing, `arty` runtime bootstrap, admin/health server, shared test clock, fault injection, seeding, local CA/TLS, identity validation, outbound HTTP, SQLite WAL storage, host registration, and event delivery. Azbus itself contains only Service Bus protocol and broker semantics.

---

## 2. Positioning relative to existing emulators

Microsoft's official Azure Service Bus Emulator ships as a multi-container Docker Compose stack requiring a separate SQL Server / Azure SQL Edge container, loads topology only from a static `Config.json` (no runtime `ServiceBusAdministrationClient` AtomPub CRUD), has no injectable test clock for TTL/lock/session/dedup expiry tests, and does not run as a standalone native binary.

Azbus differentiates on five concrete axes:

1. **Single native Rust binary** with embedded SQLite WAL (`azuniverse-store`) — zero Docker, zero SQL Server container, `< 100 ms` startup target, `--in-memory` mode for fast CI.
2. **Full runtime administration plane** — AtomPub XML REST (`ServiceBusAdministrationClient`) alongside declarative idempotent `--seed azbus.toml` (and optional import of Microsoft's `Config.json` topology format).
3. **Deterministic test clock** (`azuniverse-clock`) — test lock expiration, message TTL, dead-lettering, scheduled delivery, duplicate-detection windows, session lock expiry, and `AutoDeleteOnIdle` at exact boundaries without `sleep()`.
4. **Full AMQP 1.0 + Service Bus extensions** — sans-I/O pure-Rust zero-`unsafe` AMQP 1.0 engine (`azbus-amqp`) supporting `MSSBCBS`/`PLAIN`/`ANONYMOUS` SASL, `$cbs`, `$management`, `0x80013700` batches, sessions, transactions (`$coordinator`), AMQP-over-WebSockets, and TLS/AMQPS.
5. **Azuniverse family integration** — shared CLI flags, `--fault-injection`, local managed-identity (`DefaultAzureCredential`), local CA (`--tls-generate`), and opt-in `azuniverse up` orchestration alongside [Azuifer](https://github.com/monk-eee/azuifer) and [Azcipher](https://github.com/monk-eee/azcipher).

---

## 3. Compatibility contract and conformance

The compatibility boundary is the Azure Service Bus wire contract across:

1. **AMQP 1.0 Data Plane** (OASIS AMQP 1.0 Parts 1–5 + Microsoft Service Bus extensions).
2. **AMQP 1.0 `$cbs` & `$management` Request/Response Nodes**.
3. **AtomPub XML Administration Plane** (`api-version=2021-05` primary, `2017-04` compatibility).
4. **HTTP Data Plane REST** (`/messages`, `/messages/head`, lock/delete/renew).

Every operation is classified in the canonical JSON manifest [`crates/azbus/conformance/servicebus.json`](../../crates/azbus/conformance/servicebus.json):

| State | Meaning |
| --- | --- |
| `exact` | Observed wire behavior matches real Azure Service Bus for the tested scenario. |
| `compatible` | Official SDKs work with a documented, non-material difference. |
| `known-difference` | Implemented from documentation/SDK behavior or with a documented divergence. |
| `unsupported` | Recognized operation/feature returning the appropriate Azure error condition. |

Never claim parity beyond recorded/tested evidence.

---

## 4. Functional scope

The phases record the order in which the scope was built. They aren't release versions: all five shipped in `v0.1.0`, except the container image, which `v0.1.4` first published.

### Phase 1 — AMQP 1.0 Core, Queues, CBS & Seeding

- **AMQP 1.0 transport (`azbus-amqp`)**:
  - Protocol header negotiation (`AMQP\x00\x01\x00\x00` and SASL `AMQP\x03\x01\x00\x00`).
  - SASL mechanisms advertising `[MSSBCBS, PLAIN, ANONYMOUS]` (required by .NET, Python, JS, Java, and Go SDKs).
  - Full transport performatives: `Open`, `Begin`, `Attach`, `Flow`, `Transfer` (including multi-frame assembly and `0x80013700` Service Bus batch unpacking), `Disposition`, `Detach`, `End`, `Close`, and empty heartbeat frames.
- **Claims-Based Security (`$cbs`)**:
  - `put-token` for `servicebus.windows.net:sastoken` and `jwt` with `status-code` (`200`, `401`, `403`) and `status-description`.
  - Auth modes: `off` (dev default with `UseDevelopmentEmulator=true`), `basic`, `sas`, `jwks`.
- **Queues (core lifecycle)**:
  - Send single message and batch (`0x80013700`).
  - Receive in `PeekLock` and `ReceiveAndDelete` modes with credit-based AMQP flow control.
  - Settlements: `Accepted` (complete), `Released` (abandon, increments delivery count), `Rejected` (dead-letter with `DeadLetterReason` / `DeadLetterErrorDescription`), `Modified` (defer or abandon with annotation updates).
  - Lock expiration driven by `azuniverse-clock` (auto-release on timeout, increments delivery count, auto-dead-letter when `DeliveryCount > MaxDeliveryCount`).
  - Message TTL expiration (drop or dead-letter when `DeadLetteringOnMessageExpiration = true`).
  - `$deadletterqueue` sub-queue receive/peek/settlement (`<queue>/$deadletterqueue`).
- **`$management` link operations (queues)**:
  - `com.microsoft:peek-message` (main & DLQ, from sequence number).
  - `com.microsoft:renew-lock` (by lock token UUIDs, returns updated expiration timestamps).
  - `com.microsoft:update-disposition` (complete, abandon, defer, dead-letter with properties to modify).
  - `com.microsoft:receive-by-sequence-number` (receive deferred messages in `PeekLock` or `ReceiveAndDelete`).
  - `com.microsoft:schedule-message` & `com.microsoft:cancel-scheduled-message` (clock-driven enqueue at `ScheduledEnqueueTimeUtc`).
- **Seeding & CLI**:
  - Declarative idempotent `--seed azbus.toml` via `azuniverse-seed`.
  - CLI subcommands from `azuniverse-runtime`: `serve`, `status`, `doctor`, `reset`, `conformance export`, `env`.

### Phase 2 — Topics, Subscriptions, Rules & SQL-92 Filter Engine

- **Topics & Subscriptions**:
  - Publish to topic fans out independent message copies to every matching subscription (atomically within one SQLite write transaction).
  - Per-subscription independent sequence numbers, lock tokens, delivery counts, TTL, and `$deadletterqueue` (`<topic>/subscriptions/<sub-name>/$deadletterqueue`).
  - `$Default` rule (`1=1`) created automatically unless overridden.
- **Filter & Action Engine (`azbus::filter`)**:
  - `TrueFilter`, `FalseFilter`, `CorrelationFilter` (system properties + custom user properties).
  - `SqlFilter` (Azure Service Bus SQL-92 subset): `sys.*`, `user.*`, unqualified property lookup, boolean logic (`AND`/`OR`/`NOT`), comparisons (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`, `IN (...)`, `LIKE ... [ESCAPE ...]`, `EXISTS(...)`, arithmetic (`+`, `-`, `*`, `/`, `%`), string/numeric/boolean/NULL three-valued logic, bounded parse depth and evaluation step cap.
  - `SqlRuleAction`: `SET prop = expr`, `REMOVE prop`, writable `sys.*` properties (`sys.Label`, `sys.CorrelationId`, `sys.ReplyTo`, `sys.To`, `sys.ReplyToSessionId`, `sys.ContentType`, `sys.PartitionKey`, `sys.SessionId`, `sys.TimeToLive`, `sys.ScheduledEnqueueTimeUtc`), `DeadLetteringOnFilterEvaluationExceptions`.
- **`$management` rule operations**:
  - `com.microsoft:add-rule`, `com.microsoft:remove-rule`, `com.microsoft:enumerate-rules`.
- **Auto-forwarding & Transfer DLQ**:
  - `ForwardTo` and `ForwardDeadLetteredMessagesTo` on queues and subscriptions.
  - Hop-count / cycle detection (max 4 hops matching Azure Service Bus) and missing-destination routing to `$transferdeadletterqueue`.

### Phase 3 — Sessions, Duplicate Detection & Transactions

- **Message Sessions**:
  - `RequiresSession` enforcement (rejects messages without `SessionId`; rejects non-session receivers).
  - Session receiver attach with `com.microsoft:session-filter` (specific session ID or `null` for accept-next-available-session with active messages).
  - Exclusive session lock with `LockedUntilUtc` driven by `azuniverse-clock` (`com.microsoft:session-cannot-be-locked` on contention). When the lock runs out or another receiver takes the session, the receiver is closed with `com.microsoft:session-lock-lost`.
  - `$management` session operations: `com.microsoft:get-session-state`, `com.microsoft:set-session-state`, `com.microsoft:renew-session-lock`, `com.microsoft:get-message-sessions`, session-scoped peek/defer/renew.
- **Duplicate Detection**:
  - `RequiresDuplicateDetection` + `DuplicateDetectionHistoryTimeWindow` (20s – 7d, default 10m) keyed by `(entity, message_id)` and pruned deterministically via `azuniverse-clock`.
  - Duplicates are accepted silently without enqueueing (matching Azure Service Bus).
- **AMQP Local Transactions (`$coordinator`)**:
  - Dynamic coordinator target attach (`amqp:coordinator:list`).
  - `Declare` -> `Declared(txn-id)`, `Discharge(txn-id, fail)` (commit / rollback).
  - `TransactionalState` on `Transfer` (staged sends, including send-via cross-entity transfer) and `Disposition` (staged complete/abandon/defer/dead-letter).
  - Atomic commit in a single `azuniverse-store` write transaction; clean rollback on `fail=true` or connection disconnect.

### Phase 4 — AtomPub Administration REST, WebSockets, HTTP Data Plane, TLS & Entra ID

- **AtomPub Administration Plane (`ServiceBusAdministrationClient`)**:
  - `GET`/`PUT`/`DELETE` `/<queue>`, `/<topic>`, `/<topic>/subscriptions/<sub>`, `/<topic>/subscriptions/<sub>/rules/<rule>`.
  - `GET` `/$Resources/Queues`, `/$Resources/Topics`, `/<topic>/Subscriptions`, `/<topic>/Subscriptions/<sub>/Rules` with `$skip` / `$top` paging.
  - `GET` `/$namespaceinfo` (SKU, messaging units, timestamps).
  - Live runtime properties (`MessageCountDetails`: active, dead-letter, scheduled, transfer, transfer dead-letter counts; size in bytes; timestamps).
  - `api-version=2021-05` and `2017-04` XML schemas (`http://schemas.microsoft.com/netservices/2010/10/servicebus/connect`).
- **AMQP-over-WebSockets**:
  - HTTP/HTTPS `Upgrade: websocket` on `/$servicebus/websocket` negotiating subprotocol `amqp`, feeding directly into the same `azbus-amqp` state machine.
- **HTTP Data Plane REST**:
  - `POST /<entity>/messages` (send), `POST /<entity>/messages/head` (peek-lock), `DELETE /<entity>/messages/head` (receive-and-delete), `DELETE` / `PUT` `/<entity>/messages/<seq>/<lock>` (complete/unlock/renew), `BrokerProperties` JSON header.
- **TLS, SAS & Entra ID Authentication**:
  - `--tls-generate`, `--tls-cert/--tls-key`, `--tls-pfx` via `azuniverse-tls` for AMQPS and HTTPS.
  - HMAC-SHA256 `SharedAccessSignature` verification against seeded/configured namespace & entity authorization rules (`Manage`, `Send`, `Listen`).
  - Entra ID Bearer JWT validation via `azuniverse-identity` (`off`/`basic`/`jwks`, `--managed-identity` for `DefaultAzureCredential`, optional `--authz roles` enforcing `Azure Service Bus Data Owner`, `Azure Service Bus Data Sender`, `Azure Service Bus Data Receiver`).
- **Seeding Compatibility & Events**:
  - Optional `--import-ms-config <Config.json>` loader for Microsoft Service Bus Emulator topology files.
  - Opt-in `--events-endpoint` via `azuniverse-events` publishing `Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners` and `Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners`.

### Phase 5 — Conformance, 5-SDK Matrix, Benchmarks & Distribution

- Sanitized Azure Service Bus conformance recordings and `azbus conformance export`.
- Official 5-SDK integration matrix (.NET, Python, JavaScript, Java, Go) in CI.
- `azuniverse-bench` load suite (publish/consume throughput, p50/p99 latency, startup time, RSS).
- `AutoDeleteOnIdle`, `MaxSizeInMegabytes` / `QuotaExceeded` enforcement, `PartitionKey`/`ViaPartitionKey` wire parity, `azuniverse up --with azbus` host registration, 6-target native releases, and non-root Azure Linux OCI image.

---

## 5. System architecture

```text
Azure Service Bus SDKs (.NET, Python, JS, Java, Go) / AtomPub Admin / REST clients
                |
    azbus (arty via azuniverse-runtime, AMQP TCP/TLS + WS + AtomPub/REST, CLI, seeding)
      ├── wire   (validated domain types, entities, broker messages, AtomPub XML)
      ├── filter (Correlation, SQL-92 filter & action evaluator)
      ├── store  (BrokerStore over azuniverse-store SQLite WAL + azuniverse-clock)
      └── amqp_conn / cli
                |
        +-------+-------+
        |               |
   azbus-amqp      azuniverse-* (exact pins)
  (std-only AMQP)  (runtime, clock, store, tls, identity, faults, http, seed, events)
```

Dependencies strictly point downward. `azbus-amqp` has **zero normal dependencies** (pure `std`, zero `tokio`, zero `unsafe`). Inside `azbus`, `wire`, `filter`, and `store` stay decoupled from socket/HTTP transport types.

| Crate | Responsibility |
| --- | --- |
| `azbus-amqp` | Zero-dependency (`std`-only), sans-I/O, zero-`unsafe` AMQP 1.0 codec: Part 1 types, Part 2 frames & performatives, Part 3 messaging & `0x80013700` batches, Part 4 transactions, Part 5 SASL (`MSSBCBS`/`PLAIN`/`ANONYMOUS`), `$cbs` and `$management` helpers. |
| `azbus` | Service Bus library and `azbus` CLI binary booted directly via `azuniverse-runtime` (`arty` thread-per-core + 1-thread passive Tokio reactor, `rallocator`, `seismograph` disabled by default, `anyspawn`). Contains cohesive modules for `wire`, `filter`, `store`, `amqp_conn`, and `cli`. |

---

## 6. Port registry and SDK connection modes

Azbus reserves the **`10040` block** in the Azuniverse port registry (every port is CLI-overridable):

| Port | Flag | Protocol / Role |
| --- | --- | --- |
| `10040` | `--amqp-port` | AMQP 1.0 over TCP (plaintext by default for `UseDevelopmentEmulator=true`; AMQPS/TLS when `--tls-generate` / `--tls-cert` / `--tls-pfx` is configured). |
| `10041` | `--http-port` | AtomPub Administration REST (`ServiceBusAdministrationClient`), HTTP Data Plane REST, and AMQP-over-WebSockets (`/$servicebus/websocket`). |
| `10042` | `--admin-port` | Azuniverse admin server (`/healthz`, `/readyz`, `/status`, `/admin/peek`, `/clock` with `--test-clock`, `/faults` with `--fault-injection`). |

The HTTP listener answers only to local, private and `*.servicebus.windows.net` host names, IP addresses and names added with `--allow-host`. An `Origin`, when present, must be the address the request was sent to or one added with `--allow-origin` ([ADR-0010](../adr.d/0010-check-host-and-origin-on-the-http-listener.md)).

The admin listener stays on loopback when the data listeners bind to a non-loopback address, unless `--admin-bind same` is selected. Only `/healthz` and `/readyz` are open. All other admin routes require the Azbus bearer token, separate from Service Bus data credentials. A supervising Azuniverse 0.4.0 host receives that token in authenticated loopback registration for its admin callbacks.

### Official SDK connection strings

- **Local emulator mode (zero TLS setup, honors explicit port in all 5 SDKs):**
  ```text
  Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
  ```
- **Administration client (AtomPub on port `10041`):**
  ```text
  Endpoint=sb://127.0.0.1:10041;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
  ```
- **Standard AMQPS / Entra ID mode (`--tls-generate --auth jwks --managed-identity`):**
  Point `DefaultAzureCredential` at the local managed-identity endpoint (`IDENTITY_ENDPOINT` + `IDENTITY_HEADER`) and trust the generated local CA (`azbus-ca.pem`). When an SDK enforces fixed port `5671` without `UseDevelopmentEmulator=true`, pass `--amqp-port 5671`.

---

## 7. Persistence model (SQLite WAL)

Persistence runs on `azuniverse-store` (single dedicated writer thread + concurrent WAL reader pool, or named shared-cache `:memory:`):

- `entities`: queues, topics, and subscriptions with full Azure Service Bus metadata (`lock_duration_ms`, `default_ttl_ms`, `max_delivery_count`, `requires_session`, `requires_duplicate_detection`, `dedup_window_ms`, `dead_letter_on_expiration`, `dead_letter_on_filter_exception`, `forward_to`, `forward_dlq_to`, `enable_batched_operations`, `max_size_mb`, `status`, `next_sequence_number`, `created_at_ms`, `updated_at_ms`).
- `rules`: subscription rules (`topic`, `subscription`, `name`, `filter_kind`, `filter_payload`, `action_sql`, `created_at_ms`).
- `messages`: brokered messages per entity/sub-queue (`main` | `dlq` | `transfer_dlq`), `sequence_number`, `state` (`active` | `scheduled` | `locked` | `deferred`), `lock_token` (16-byte UUID), `locked_until_ms`, `delivery_count`, `enqueued_at_ms`, `scheduled_enqueue_ms`, `expires_at_ms`, `message_id`, `session_id`, `partition_key`, `correlation_id`, `content_type`, `subject`, `to_addr`, `reply_to`, `reply_to_session_id`, `dead_letter_source`, `dead_letter_reason`, `dead_letter_description`, `application_properties_json`, `annotations_json`, `body` (BLOB), `body_format` (`data` | `amqp_value` | `amqp_sequence`).
- `sessions`: per-entity session state blobs and active session lock (`session_id`, `locked_by_conn`, `locked_until_ms`, `state_blob`).
- `dedup_window`: `(entity_path, message_id, expires_at_ms)` indexed for O(log N) lookup and clock-driven sweep.
- `transactions`: staged sends and settlements keyed by `txn_id` and owning connection ID, committed atomically or purged on rollback/disconnect.

---

## 8. Seeding (`azbus.toml`)

Declarative seeding uses `azuniverse-seed` and is idempotent (re-running with the same file updates metadata without duplicating messages):

```toml
[namespace]
name = "local-azbus"
default_sas_key_name = "RootManageSharedAccessKey"
default_sas_key = "local-only-not-a-real-sas-key"

[[queues]]
name = "orders"
lock_duration = "PT1M"
max_delivery_count = 10
default_message_ttl = "P14D"
requires_session = false
requires_duplicate_detection = false
dead_lettering_on_message_expiration = true

[[topics]]
name = "events"
default_message_ttl = "P14D"

  [[topics.subscriptions]]
  name = "high-priority"
  lock_duration = "PT30S"
  max_delivery_count = 5

    [[topics.subscriptions.rules]]
    name = "urgent-only"
    sql_filter = "priority >= 3 AND user.region = 'apac'"
    sql_action = "SET processed_by = 'urgent-sub'"
```

---

## 9. Local safety and non-goals

- **Loopback default:** Binds `127.0.0.1` unless explicitly configured. `--test-clock` and `--fault-injection` refuse non-loopback binds via `azuniverse_runtime::validate_bind_safety`.
- **Sanitization:** SAS keys, SAS tokens, and JWTs must not be logged or recorded. Wire cassettes redact `SaslInit` credentials and `$cbs` `put-token` bodies before they reach disk ([ADR-0009](../adr.d/0009-amqp-wire-cassettes.md)).
- **Explicit non-goals for `v0.x`:** Geo-disaster recovery pairing, multi-node cluster replication, Azure Resource Manager (ARM) control-plane provisioning APIs, and Premium dedicated messaging-unit quota billing.
