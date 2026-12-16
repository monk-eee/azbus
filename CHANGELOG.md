# Changelog

All notable changes to Azbus will be documented in this file.

## Unreleased

- Initial two-crate workspace scaffold (`azbus-amqp` and `azbus`) pinning `azuniverse-*` `=0.2.1` and Microsoft Oxidizer/`arty`.
- Product specification (`docs/specs/azbus.md`) and foundational ADRs (`ADR-0001` through `ADR-0008`).
- Sans-I/O pure-Rust AMQP 1.0 codec, SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, and queue send/batch/receive/settle on the `10040` port block.
- `<queue>/$management` AMQP operations: `peek-message`, `renew-lock`, `update-disposition` (including `defer`), `receive-by-sequence-number`, `schedule-message`, and `cancel-scheduled-message`.
- Idempotent `--seed azbus.toml` via `azuniverse-seed` (`=0.2.1`), SQLite schema v2 (`scheduled_enqueue_ms`), `azbus doctor`, and `azbus reset --yes`.
- 5-SDK verification matrix (`.NET`, `Python`, `JavaScript`, `Java`, `Go`) in `.github/workflows/sdk-matrix.yml` and sanitized AMQP 1.0 wire cassettes (`--record-dir`, offline duplex replay in `tests/cassettes/`, ADR-0009).
- 6-target native release packaging (`release.yml`, `publish-crates.yml`, `packaging/`, non-root Azure Linux `Dockerfile`, `docs/releases.md`).
- Topics, subscriptions, bounded recursive-descent SQL-92 filter & action engine (`SET`/`REMOVE`), correlation filters, `$management` rule CRUD, and 4-hop auto-forwarding with `$transferdeadletterqueue` (SQLite schema v3–v4).
- Clock-driven duplicate detection (`dedup_window`), exclusive message sessions (`sessions`, `com.microsoft:session-filter`, `com.microsoft:locked-until-utc`, session `$management` ops, SQLite schema v5), and AMQP 1.0 Part 4 `$coordinator` local transactions (`Declare`/`Discharge`, atomic SQLite commit/rollback, verified with `.NET` `TransactionScope`).
- Port `10041` HTTP server on `arty` (`azuniverse-runtime::serve_arty`): AtomPub Administration REST (`api-version=2021-05`/`2017-04`, live `CountDetails`, verified with `.NET` `ServiceBusAdministrationClient`) and HTTP Data Plane REST (`/<entity>/messages`, `/messages/head`, complete/unlock/renew).
- AMQP-over-WebSockets (`GET /$servicebus/websocket`, `Sec-WebSocket-Protocol: amqp`) streaming binary frames over a bounded 64 KiB duplex pipe into `serve_connection`, plus `--tls-generate` / `--tls-cert/--tls-key` / `--tls-pfx` via `azuniverse-tls` (`=0.2.1`) serving AMQPS (port `10040`) and HTTPS/WSS (port `10041`).
- Dual SAS HMAC-SHA256 and Entra ID (`azuniverse-identity` `=0.2.1`) authentication & RBAC (`--auth off|sas|basic|jwks`, `--authz off|roles`, `--managed-identity` serving OpenID/JWKS and `/metadata/identity/oauth2/token` on port `10041`) enforced across AMQP `$cbs` and HTTP/AtomPub, plus `--import-ms-config <Config.json>` for Microsoft Service Bus Emulator topology files.
- Canonical conformance manifest (`specs/conformance/servicebus.json`) with `azbus conformance export --format json|markdown`, opt-in `--events-endpoint` Event Grid delivery via `azuniverse-events` (`=0.2.1`), and structural split of `amqp_conn.rs` into connection (`amqp_conn.rs`) and delivery (`amqp_delivery.rs`) modules.
- `MaxSizeInMegabytes` (`QuotaExceeded` / `com.microsoft:quota-exceeded` / HTTP `403`) enforcement and clock-driven `AutoDeleteOnIdle` entity lifecycle sweeps (SQLite schema v6), plus unified single-binary integration test harness (`crates/azbus/tests/integration/`).
- Cross-entity send-via AMQP transactions (`com.microsoft:transfer-destination-address`, verified with live `.NET` `EnableCrossEntityTransactions = true`, bringing `specs/conformance/servicebus.json` to 19/19 `compatible`) and `azuniverse-bench` (`=0.2.1`) load/latency benchmark example (`crates/azbus/examples/bench.rs`).
- `azuniverse up --with azbus` orchestration support: `--shutdown-on-stdin-eof` graceful exit and loopback-guarded `AZUNIVERSE_ADMIN_URL` `/discovery/register` registration and deregistration.
