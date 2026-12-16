# Azbus

<p align="center">
  <img src="assets/azbus_logo.jpg" alt="Azbus logo" width="360">
</p>

**A single-binary Rust Azure Service Bus emulator built on [Azuniverse](https://github.com/monk-eee/azuniverse).**

Run official Azure Service Bus SDKs (.NET, Python, JavaScript, Java, and Go) locally over AMQP 1.0 without Docker or SQL Server containers. Azbus aims for full Azure Service Bus coverage — queues, topics, subscriptions, SQL-92 filters and actions, `$management` operations, sessions, duplicate detection, local transactions, AtomPub Administration REST, AMQP-over-WebSockets, TLS, and dual SAS/Entra ID authentication — backed by SQLite WAL and an injectable test clock.

> Personal open-source project. Not affiliated with, endorsed by, or supported by Microsoft. "Azure" and "Azure Service Bus" are used only to describe wire compatibility. **Never put production secrets, real SAS keys, or sensitive payloads into Azbus.**

## Status

**Active build-out (`v0.1.0`–`v0.4.0` core complete; `v0.5.0+` conformance & benchmarks next).**
The two-crate Rust workspace (`azbus-amqp` and `azbus`) runs on published `azuniverse-*` `=0.2.1` crates and the Microsoft Oxidizer/`arty` runtime. All five official Azure Service Bus SDKs (`.NET`, `Python`, `JavaScript`, `Java`, and `Go`) pass CI (`sdk-matrix.yml`) over `127.0.0.1:10040` (`UseDevelopmentEmulator=true`):

- **Queues & `$management` (`v0.1.0`)**: SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, single & `0x80013700` batch send, `PeekLock`/`ReceiveAndDelete`, `Complete`/`Abandon`/`DeadLetter`, `$deadletterqueue`, `peek-message`, `renew-lock`, `update-disposition`, `defer` + `receive-by-sequence-number`, `schedule-message`/`cancel-scheduled-message`, SQLite WAL persistence with `TestClock`, idempotent `--seed azbus.toml`, sanitized AMQP wire cassettes (`--record-dir`), and `status`/`doctor`/`reset --yes`/`env` CLI commands.
- **Topics, Subscriptions & SQL-92 (`v0.2.0`)**: Atomic topic fan-out, bounded SQL-92 filter & rule action engine (`SET`/`REMOVE`), correlation filters, `$management` rule CRUD (`enumerate-rules`/`add-rule`/`remove-rule`), and 4-hop `ForwardTo` / `ForwardDeadLetteredMessagesTo` with `$transferdeadletterqueue` loop protection.
- **Sessions, Dedup & Transactions (`v0.3.0`)**: Clock-driven duplicate detection windows, exclusive message session locks (`com.microsoft:session-filter`, `com.microsoft:locked-until-utc`, `get/set-session-state`, `renew-session-lock`, `get-message-sessions`), and AMQP 1.0 Part 4 `$coordinator` local + cross-entity send-via transactions (`Declare`/`Discharge`, `com.microsoft:transfer-destination-address`, staged atomic commit/rollback, verified with live `.NET` `TransactionScope` + `EnableCrossEntityTransactions`).
- **AtomPub, HTTP REST, WebSockets, TLS, Auth & `Config.json` (`v0.4.0`)**: Port `10041` served on `arty` via `azuniverse-runtime::serve_arty` with AtomPub XML CRUD (`/$namespaceinfo`, `/$Resources/Queues`, `/$Resources/Topics`, queues, topics, subscriptions, rules, live `CountDetails`, verified with live `.NET` `ServiceBusAdministrationClient`), HTTP Data Plane REST (`POST /messages`, `POST`/`DELETE /messages/head`, complete/unlock/renew), AMQP-over-WebSockets (`/$servicebus/websocket`, subprotocol `amqp`), `--tls-generate` / `--tls-cert/--tls-key` / `--tls-pfx` via `azuniverse-tls` (`=0.2.1`) for AMQPS & HTTPS/WSS, dual SAS HMAC-SHA256 + Entra ID JWKS / `--managed-identity` / `--authz roles` via `azuniverse-identity` (`=0.2.1`), and `--import-ms-config <Config.json>`.
- **Conformance, Events, Quotas, Lifecycle, Benchmarks & Host Integration (`v0.5.0`)**: Canonical conformance manifest ([`crates/azbus/conformance/servicebus.json`](crates/azbus/conformance/servicebus.json), 19/19 `compatible`, zero `known-difference`/`unsupported`) exported via `azbus conformance export --format json|markdown`, opt-in `--events-endpoint` Event Grid delivery (`Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners` and `Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners`) via `azuniverse-events` (`=0.2.1`), `MaxSizeInMegabytes` (`QuotaExceeded`) enforcement, clock-driven `AutoDeleteOnIdle` entity lifecycle sweeps, `azuniverse-bench` (`=0.2.1`) load/latency benchmark (`cargo run --release --locked -p azbus --example bench`), and `azuniverse up --with azbus` orchestration (`--shutdown-on-stdin-eof` + `AZUNIVERSE_ADMIN_URL` discovery registration).

## Quick start

Install via Homebrew (macOS & Linux):

```sh
brew install monk-eee/tap/azbus
azbus serve --in-memory --queue orders
```

Or run from source on the Azuniverse `10040` port block:

```sh
cargo run --locked -p azbus --bin azbus -- serve --in-memory --queue orders
```

Connect with an official Azure Service Bus SDK using the standard development-emulator connection string:

```text
Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Check health on the admin port:

```sh
curl http://127.0.0.1:10042/healthz
```

## Default ports

Every port can be overridden via CLI flags (`--amqp-port`, `--http-port`, `--admin-port`).

| Port | Role |
| --- | --- |
| `10040` | AMQP 1.0 TCP listener (plaintext for `UseDevelopmentEmulator=true`, AMQPS when TLS is enabled) |
| `10041` | HTTP/HTTPS listener (AtomPub Administration REST, HTTP Data Plane, AMQP-over-WebSockets) |
| `10042` | Azuniverse admin server (`/healthz`, `/readyz`, `/status`, `/metrics`) |

## Workspace crates

| Crate | Responsibility |
| --- | --- |
| [`azbus-amqp`](crates/azbus-amqp) | Zero-dependency (`std`-only), sans-I/O, zero-`unsafe` AMQP 1.0 codec, SASL (`MSSBCBS`/`PLAIN`/`ANONYMOUS`), `$cbs`, `$management`, `0x80013700` batches |
| [`azbus`](crates/azbus) | Service Bus library and `azbus` CLI binary (`wire`, `filter`, `store`, `amqp_conn`, `cli` modules) on `azuniverse-*` (`arty` + Oxidizer + SQLite WAL) |

## Run checks locally

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo deny --all-features --locked check
```

Repository audits (Python 3.11+, stdlib only):

```sh
uv run scripts/audit-docs.py
uv run scripts/audit-file-size.py
uv run scripts/audit-packages.py
uv run scripts/test_audits.py
```

## Project docs

| Start here | What you'll find |
| --- | --- |
| [Product specification](docs/specs/azbus.md) | Target scope (`v0.1.0`–`v0.5.0+`), AMQP/AtomPub/SQL-92 design, schema, and port contract |
| [Architecture decision records](docs/adr.d/README.md) | Design choices, alternatives, and verification criteria |
| [SDK matrix probes](tests/sdk/README.md) | Official `.NET`, `Python`, `JavaScript`, `Java`, and `Go` verification suites |
| [Differential harness](tests/differential/README.md) | Offline-first live-Azure vs Azbus 12-scenario differential conformance suite |
| [AMQP wire cassettes](tests/cassettes/README.md) | Sanitized AMQP 1.0 transcripts replayed offline in `cargo test` (ADR-0009) |
| [Onboarding](ONBOARDING.md) | Mental model, workspace layering, and getting started |
| [Contributing](CONTRIBUTING.md) | Validation commands, DCO sign-off, and PR discipline |
| [Agent instructions](AGENTS.md) | Rust, safety, and Oxidizer/`arty` engineering rules |
| [Changelog](CHANGELOG.md) | Release history and unreleased milestones |
| [Security policy](SECURITY.md) | Test-tool threat boundary and private vulnerability reporting |
| [Code of conduct](CODE_OF_CONDUCT.md) | Community standards and private reporting |

Licensed under either the [MIT License](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE), at your option.
