# ADR-0009: Sanitized AMQP 1.0 wire cassettes and offline SDK replay

- **Status:** Accepted

## Context

`azuniverse-testkit` models stateless HTTP request/response cassettes (`RecordedRequest -> RecordedResponse`), which fits REST surfaces such as AtomPub Administration (`v0.4.0`) and HTTP Data Plane. Azure Service Bus's primary data plane, however, is a stateful, bidirectional binary AMQP 1.0 frame stream (SASL negotiation, `Open`/`Begin`/`Attach`/`Flow`, server-pushed `Transfer` deliveries, unsettled `Disposition` echoes, `$cbs`, and `$management`).

Live testing against official `.NET`, `Python`, `JavaScript`, `Java`, and `Go` SDKs already uncovered subtle per-SDK wire quirks (full `amqps://` link URIs in Python `pyamqp`, empty `Rejected()` settlement echoes, and `x-opt-lock-token` in `DeliveryAnnotations` for Go). Without recorded AMQP wire transcripts, reproducing those exact byte-level exchanges offline during `cargo test` requires spinning up five external language toolchains and network access.

## Decision and scope

Azbus adds a bounded AMQP 1.0 wire cassette recorder and offline structural replayer in `crates/azbus/src/cassette.rs`, keeping `azbus-amqp` zero-dependency (`std`-only):

- **Cassette schema (`schema_version = 1`):** JSON document (`AmqpCassette`) recording metadata (`sdk`, `description`, `queues`) and ordered `connections`, each containing ordered `c2s`/`s2c` protocol headers and binary AMQP/SASL frames (`dir`, `kind`, `channel`, human-readable `summary`, and lowercase hex wire payload).
- **Mandatory pre-disk sanitization:** Every recorded frame passes through `sanitize_frame` before buffering or writing to disk:
  - `SaslInit.initial_response` is redacted so PLAIN/SAS credentials never reach disk.
  - `$cbs` `put-token` message bodies (SAS tokens and Entra Bearer JWTs) are replaced with `"<redacted-token>"`.
  - Any `SharedAccessSignature ...` or `Bearer ...` substrings in recorded summaries are stripped.
- **Opt-in recording:** `azbus serve --record-dir <DIR>` records sanitized connection transcripts into `<DIR>/cassette.json` on shutdown. Recording is off by default with zero runtime overhead when disabled. Recordings keep message bodies, so only the user who runs Azbus can open the file.
- **Offline structural replay (`replay_cassette`):** Replays recorded `c2s` headers/frames directly into `serve_connection` over an in-memory `tokio::io::duplex` stream (no TCP ports, no network, no external SDK runtimes), remapping runtime-minted 16-byte lock tokens between recorded and live executions and structurally comparing every `s2c` frame (protocol headers, SASL frames, performative kinds, error conditions, `$cbs`/`$management` status codes, message bodies, sequence numbers, and `DeadLetterReason`) while tolerating nondeterministic timestamps and fresh lock-token UUIDs.
- **Boundary rule:** AMQP cassettes stay inside `Azbus` until a second AMQP product (such as Event Hubs) demonstrates reuse per the rule of three.

## Alternatives and consequences

- **Force AMQP frames into `azuniverse-testkit`'s HTTP `Cassette`:** Rejected; AMQP 1.0 is bidirectional and stateful with multiplexed links and server-pushed deliveries, not HTTP request/response pairs.
- **Rely exclusively on live CI SDK runs (`sdk-matrix.yml`):** Rejected; live SDK runs catch real SDK drift on CI, while offline AMQP cassettes give sub-second deterministic regression checks in `cargo test` on every developer machine without installing .NET/Python/Node/Java/Go.
- **Consequence:** Sanitized cassettes under `tests/cassettes/` must be reviewed like code and verified by automated secret-leak assertions.

## Verification criteria

- Unit tests prove `sanitize_frame` strips `SaslInit` PLAIN secrets and `$cbs` `put-token` SAS/JWT tokens before serialization.
- Offline replay integration tests (`crates/azbus/tests/amqp_cassettes.rs`) replay real sanitized cassettes captured from unmodified `.NET`, `Python`, and `JavaScript` official SDKs through `serve_connection` over `tokio::io::duplex` with zero network access and pass in `cargo test --locked --workspace --all-features`.

## Rollout and rollback

Implemented in `crates/azbus/src/cassette.rs` with `--record-dir` on `azbus serve` and initial `.NET`, `Python`, and `JavaScript` cassettes under `tests/cassettes/`. Future milestones can also capture sanitized differential cassettes against real Azure Service Bus namespaces using the same schema.
