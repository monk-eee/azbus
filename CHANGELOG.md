# Changelog

All notable changes to Azbus will be documented in this file.

## Unreleased

- **Security: the HTTP and WebSocket listener (port `10041`) refuses requests from other websites.** Everyone who runs Azbus should upgrade, even if it only listens on `127.0.0.1`. Requests to a host name Azbus doesn't know, and browser requests from another web origin, now get `403`. Local addresses, IP addresses, Compose service names, `*.internal`, `*.local`, `*.invalid`, `*.test` and `*.servicebus.windows.net` need no setting. For any other host name, add `--allow-host NAME` or set `AZBUS_ALLOW_HOST`. For a web app that calls Azbus from the browser, add `--allow-origin ORIGIN` or set `AZBUS_ALLOW_ORIGIN`. This covers port `10041`; AMQP on port `10040` is unchanged.
- **WebSockets work with the official .NET, Python, JavaScript and Java SDKs.** Azbus now accepts the trailing slash that .NET adds to the path and the `AMQPWSB10` protocol name that the others ask for. Before this, WebSocket connections from .NET, Python and JavaScript failed. CI now tests all five SDKs over WebSocket and TLS. Large messages in both directions at once no longer hang the connection.
- `ServerOptions` and `HttpState` have a new field for these settings. This only affects Rust code that builds them directly.
- **Large sends no longer break the connection.** Activity on any queue could interrupt Azbus while it was reading a large message. The connection then dropped and the message wasn't stored. SDKs saw an error and could retry, but a fire-and-forget send was lost without one. In rare cases, content that contained AMQP frames could be stored as a separate message.
- **Container image:** releases now publish `ghcr.io/monk-eee/azbus` for amd64 and arm64. The README sent people to this image before it existed. Linux binaries now run on systems with glibc 2.36 or later.

## [0.1.3] - 2026-12-19

- **Read-only non-destructive `/admin/peek/{*entity}` endpoint (`#30`):** Added loopback `GET /admin/peek/{*entity}?subqueue=active|deadletter|transfer_dlq&count=32` on the admin listener (port `10042`) supporting queues and topic subscriptions (`<topic>/Subscriptions/<sub>`) without locking messages or incrementing `delivery_count`, backing the Azuniverse Workbench UI Service Bus Queue Explorer (ADR-0013).
- **Documentation (`#29`):** Refreshed `README.md` with standalone Homebrew/crates.io/GHCR usage, Azuniverse interoperability (Azguard JWKS + host supervision + family table), and copy-pasteable GitHub Actions + Azure DevOps Pipelines CI recipes.

## [0.1.2] - 2026-12-18

- **Live-refreshing external JWKS auth (`#22`, `#24`):** Added `--jwks-file`, `--jwks-url`, `--jwks-issuer`, and `--jwks-audience` backed by `azuniverse-identity::RemoteJwksValidator` so Azbus enforces Entra ID / Azguard RS256 tokens and roles and picks up live key rotations automatically without restart.
- **Per-link AMQP session locks & 12/12 live Azure differential parity (`#23`):** Fixed same-connection `AcceptSessionAsync` contention by scoping session lock ownership to each AMQP receiver link (`{conn}:{link}`), archived sanitized live Azure Service Bus Standard differential and AtomPub/HTTP captures (`tests/differential/evidence/`), and promoted 8 directly verified operations to `exact` in `crates/azbus/conformance/servicebus.json`.
- **Live HTTP `BrokerProperties` parity & offline evidence replay (`#26`):** Added `"State": "Active"`, `"TimeToLive"` (seconds), and auto-assigned 32-hex UUID v4 `MessageId` on HTTP `POST /<entity>/messages`, plus an offline integration test replaying all 7 archived live HTTP/AtomPub captures.
- **Azuniverse `=0.3.0` & Oxidizer lockstep (`#25`):** Upgraded all workspace `azuniverse-*` pins to `=0.3.0` (`arty 0.8`, `anyspawn 0.13`, `bytesbuf 0.16`, `fetch 0.23`, `tick 0.11`).

## [0.1.1] - 2026-12-16

- Opt-in deterministic fault injection (`--fault-injection` / `--fault-seed`) built directly on `azuniverse-faults` (`=0.2.1`): mounts `/faults` and `/faults/{id}` on the loopback admin server (port `10042`) and evaluates rules on HTTP/AtomPub (`10041`, including `Retry-After`) and AMQP queue/topic sends (`10040`, mapping to `com.microsoft:server-busy`, `amqp:resource-limit-exceeded`, or connection reset).
- Offline-first 12-scenario live-Azure differential conformance harness (`tests/differential/`) with mandatory secret/hostname redaction and structural diff reporting.
- `brew audit`-clean Homebrew formula generation (`packaging/homebrew.py`, `<= 80`-char `desc`, no redundant `version` line) and full Python packaging/differential test coverage in CI.

## [0.1.0] - 2026-12-16

Initial release of Azbus — single-binary pure-Rust Azure Service Bus emulator built on `azuniverse-*` (`=0.2.1`) and Microsoft Oxidizer/`arty`.

- Two-crate workspace (`azbus-amqp` zero-dependency sans-I/O codec + `azbus` broker library & CLI) verified against all 5 official Azure Service Bus SDKs (`.NET`, `Python`, `JavaScript`, `Java`, `Go`) in CI.
- AMQP 1.0 transport on port `10040`: SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, single & `0x80013700` batch send, `PeekLock`/`ReceiveAndDelete`, `Complete`/`Abandon`/`Defer`/`DeadLetter`, `$deadletterqueue`, and `<entity>/$management` (`peek-message`, `renew-lock`, `update-disposition`, `receive-by-sequence-number`, `schedule-message`, `cancel-scheduled-message`, rule CRUD, session CRUD).
- Topics, subscriptions, bounded recursive-descent SQL-92 filter & action engine (`SET`/`REMOVE`), correlation filters, and 4-hop `ForwardTo`/`ForwardDeadLetteredMessagesTo` with `$transferdeadletterqueue` loop protection.
- Clock-driven duplicate detection (`dedup_window`), exclusive message sessions (`com.microsoft:session-filter`, `com.microsoft:locked-until-utc`), and AMQP 1.0 Part 4 `$coordinator` local + cross-entity send-via transactions (`com.microsoft:transfer-destination-address`, verified with live `.NET` `TransactionScope` + `EnableCrossEntityTransactions`).
- Port `10041` HTTP/HTTPS server on `arty` (`azuniverse-runtime::serve_arty`): AtomPub Administration REST (`api-version=2021-05`/`2017-04`, live `CountDetails`, verified with `.NET` `ServiceBusAdministrationClient`), HTTP Data Plane REST, and AMQP-over-WebSockets (`/$servicebus/websocket`, subprotocol `amqp`).
- `--tls-generate` / `--tls-cert/--tls-key` / `--tls-pfx` via `azuniverse-tls` (`=0.2.1`), dual SAS HMAC-SHA256 + Entra ID JWKS/`--managed-identity`/`--authz roles` via `azuniverse-identity` (`=0.2.1`), opt-in `--events-endpoint` Event Grid delivery via `azuniverse-events` (`=0.2.1`), `MaxSizeInMegabytes` (`QuotaExceeded`) & clock-driven `AutoDeleteOnIdle` (SQLite schema v6).
- Idempotent `--seed azbus.toml`, `--import-ms-config <Config.json>`, sanitized AMQP 1.0 wire cassettes (`--record-dir`), `azbus conformance export` (`19/19 compatible`), `azuniverse-bench` load benchmark (`--example bench`), `azuniverse up --with azbus` orchestration (`--shutdown-on-stdin-eof` + `AZUNIVERSE_ADMIN_URL`), 6-target native release packaging, and non-root Azure Linux `Dockerfile`.
