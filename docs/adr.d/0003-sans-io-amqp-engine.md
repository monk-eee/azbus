# ADR-0003: Own a sans-I/O pure-Rust AMQP 1.0 codec and transport engine

- **Status:** Accepted

## Context

Every official Azure Service Bus SDK (.NET `Azure.Messaging.ServiceBus`, Python `azure-servicebus`, JavaScript `@azure/service-bus`, Java `azure-messaging-servicebus`, and Go `azservicebus`) speaks AMQP 1.0 (OASIS Parts 1–5) plus Azure Service Bus-specific wire extensions:

- `MSSBCBS` SASL mechanism (required by the .NET SDK even with `UseDevelopmentEmulator=true`), alongside `PLAIN` and `ANONYMOUS`.
- `$cbs` put-token link request/response semantics.
- `$management` link request/response operations (`com.microsoft:peek-message`, `renew-lock`, `update-disposition`, `receive-by-sequence-number`, `schedule-message`, `cancel-scheduled-message`, session and rule operations).
- Service Bus batch message format `0x80013700` (list of `Data` sections each wrapping an encoded inner AMQP message).
- Service Bus descriptors and annotations (`com.microsoft:session-filter`, `com.microsoft:server-filter`, `x-opt-locked-until`, `x-opt-sequence-number`, `x-opt-enqueued-time`, `x-opt-scheduled-enqueue-time`, `x-opt-deadletter-source`, 16-byte UUID lock-token delivery tags, and `$coordinator` local transactions).

Evaluating existing Rust crates (`fe2o3-amqp`) revealed two structural conflicts with Azbus's architecture:

1. `fe2o3-amqp` tightly couples its connection/session/link engines to `tokio::spawn`, bypassing the family's `arty`/`anyspawn` execution boundary ([ADR-0004](0004-oxidizer-and-arty-runtime.md)).
2. Supporting Service Bus-specific server-side extensions, SDK-specific quirks, and strict bounded parsing under `#![forbid(unsafe_code)]` requires owning the wire codec directly.

## Decision and scope

Azbus implements its own sans-I/O, pure-Rust, zero-`unsafe`, zero-`tokio` AMQP 1.0 codec and protocol state machine in `crates/azbus-amqp`:

- **Bounded decoding:** Hard limits on frame size, nesting depth, element count, and string/binary length prevent OOM or stack overflow from malformed or fuzzed input.
- **Full AMQP 1.0 coverage:** Part 1 type system (`Value`, `Descriptor`), Part 2 protocol headers + frames + 9 transport performatives (`Open`, `Begin`, `Attach`, `Flow`, `Transfer`, `Disposition`, `Detach`, `End`, `Close`), Part 3 messaging sections + delivery states + `0x80013700` batch format, Part 4 transactions (`Coordinator`, `Declare`, `Declared`, `Discharge`, `TransactionalState`), and Part 5 SASL (`SaslMechanisms`, `SaslInit`, `SaslOutcome`).
- **Sans-I/O boundary:** `azbus-amqp` operates purely on byte buffers and typed frames/messages with zero external dependencies (`std` only). Socket reads/writes, TLS, WebSockets, and task spawning live solely in `azbus` on `arty`.

## Alternatives and consequences

- **Wrap `fe2o3-amqp` acceptor:** Rejected; spawns background tasks directly on Tokio, adds a heavy transitive dependency graph, and makes Azure Service Bus wire quirks harder to match byte-for-byte.
- **Embed a C/Java broker (ActiveMQ Artemis / Qpid):** Rejected; violates single native Rust binary and `#![forbid(unsafe_code)]`.
- **Consequence:** Azbus owns AMQP 1.0 conformance and must pair `azbus-amqp` with comprehensive roundtrip unit tests, malformed-input boundary tests, Bolero fuzzing, and real official SDK verification.

## Verification criteria

- `azbus-amqp` compiles under `#![forbid(unsafe_code)]`, `clippy::unwrap_used = "deny"`, `clippy::expect_used = "deny"` with zero `tokio` dependencies.
- Roundtrip tests cover primitive/compound/described types, SASL frames, all 9 performatives, message sections, `0x80013700` batches, `$cbs` messages, and truncated/over-deep malformed frames.
- An unmodified official Azure Service Bus SDK completes the SASL (`MSSBCBS`) + AMQP `Open`/`Begin`/`Attach` + `$cbs` put-token + queue send/receive roundtrip against `azbus`.

## Rollout and rollback

Initial codec + SASL + `$cbs` + queue send/receive performatives land in the bootstrap spike; `$management`, sessions, and `$coordinator` transactions extend the same `azbus-amqp` codec in subsequent milestones.
