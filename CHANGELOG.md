# Changelog

All notable changes to Azbus will be documented in this file.

## [Unreleased]

### Added

- CI replays the README's `<!-- replay -->` blocks (`azbus --version`, `azbus --help`, and an
  in-memory `serve` probed on `/readyz` and `/healthz`) against the build on every system the
  Rust checks run on, with Azuniverse's shared `replay-docs.py` and a new
  [replay.toml](replay.toml); see
  [CONTRIBUTING](CONTRIBUTING.md#replaying-documented-commands) (Azuniverse ADR-0032).
- `azbus.exe` has Windows version details. Its product name, version, description and
  copyright now show in Windows and in code-signing checks; see
  [Releases and packaging](docs/releases.md#release-targets).

### Fixed

- **The docs no longer list a `/metrics` admin route.** Azbus doesn't serve one:
  `GET /metrics` on the admin port answers `404`.

## [0.3.0] - 2026-12-30

Azbus now uses [Azuniverse 0.4.0](https://github.com/monk-eee/azuniverse/releases/tag/v0.4.0). Update scripts that call the admin API when you upgrade. AMQP, WebSockets and Azure REST authentication are unchanged.

### What may break

- **The admin API now requires a bearer token.** The startup log gives the private token file's path. Use the same `--location` or `--admin-token-file` for `azbus status`. `/healthz`, `/readyz`, and `azbus status --ready` don't need a token.
- **The admin listener stays on loopback by default,** even when the data listeners aren't on loopback. Use `--admin-bind same` only if you need to expose admin. Supervised registration uses the authenticated Azuniverse 0.4.0 contract.

## [0.2.1] - 2026-12-24

Upgrade if you use `--in-memory` or sessions, leave connections idle, send large messages, or use `--test-clock` together with `--tls-generate`.

**If Azbus doesn't start after this update because its certificate has the wrong date,** delete `local-ca.pem` in the data folder, start Azbus and trust the new certificate. That can happen if you used `--test-clock` and `--tls-generate` with `--location`.

### What may break

- **Azbus closes a session receiver that doesn't renew its session when the lock runs out,** after one minute unless the queue or subscription says otherwise. Until now, it could go on as long as nobody else took the session. If you see `SessionLockLost`, renew the session while you work, or raise the lock duration. The .NET SDK may report it about 60 seconds late if it was waiting for a message at that moment.
- **Rust code:** `AmqpCassette::save` no longer creates the folder, so create it before you save.

### Fixes

- **Requests no longer fail by chance with `--in-memory`.** When several clients used Azbus at once, a request could fail with a 500 and "database is deadlocked" or "database table is locked" ([#48](https://github.com/monk-eee/azbus/issues/48)). Data on disk was never affected.
- **Sessions now work with the Go SDK. They didn't in any earlier version,** although the README said that Azbus supports sessions with all five SDKs. Azbus refused every session receiver from Go.
- **The Go SDK shows why Azbus refused a sender or receiver.** It showed an error about the settlement mode instead.
- **The .NET SDK no longer waits for 60 seconds and then loses its session.** That happened now and then, when it asked for more messages than it got at once.
- **Idle connections stay open.** Azbus sent nothing on a quiet connection, so clients such as the .NET SDK closed it after 60 seconds, and a session receiver lost its session.
- **Other users of the computer can't open your messages and keys.** With `--location`, the database could be readable for others, and on Windows also the private key of the local certificate authority, if the folder was. The same goes for recordings made with `--record-dir`, which contain message bodies. Azbus now closes these files when it starts, existing ones too. On Windows it also closes a data folder that it creates. It leaves an existing folder as it is, and logs a warning with the command that helps if others can add files there. In the default JSON log, that command has extra backslashes on Windows, so use `--log-format text` to copy it.

  If you can't update yet, stop Azbus and protect the data directory yourself. Do the same with a recordings folder:
  - **On Windows**, copy it into your user profile, use the copy and delete the old one. Don't move it, because a moved folder keeps its old permissions. If you don't trust the other users, start with a new, empty data directory there instead, because a copy keeps anything they changed.
  - **On Linux and macOS**, run `chmod 700` on it. Other users then can't read `azbus-ca.pem` in it either, so give them a copy if they need it.

- **A recording that can't be saved is reported in the log.** Azbus used to say nothing.
- **A session is free again as soon as its receiver is gone.** It could stay locked until the lock ran out: after Azbus restarted with `--location`, or when a client ended its AMQP session but kept the connection open.
- **The messages of a session stay in order when the receiver changes.** The next receiver could get later messages before those that the first one took but didn't settle. A receiver that had lost its session could also keep taking messages from it. As in Azure, closing a session doesn't raise the delivery count of its messages.
- **A receiver learns that it has lost its session.** When the lock runs out, or another receiver takes the session, Azbus closes the receiver with `com.microsoft:session-lock-lost`, as Azure does. The .NET SDK reports `SessionLockLost`.
- **Renewing a session also renews the locks of its messages.** A receiver that worked longer than the lock duration got its messages a second time and couldn't settle them.
- **A queue or subscription with sessions never delivers without locking the session.** Azbus did so if its check of the queue failed. It now refuses the receiver, and the client can try again.
- **A client without permission no longer locks a session.** With sign-in turned on, Azbus refused its receiver, but the session stayed locked until that client disconnected.
- **A send that stops halfway leaves nothing behind.** When a client disconnected while it sent a message above 256 KB over HTTP, parts of the message could take up space until the next start.
- **HTTPS and AMQPS work with a moved test clock.** The certificate got the date of `--test-clock`. With a date far in the future, clients refused it, and Azbus didn't start again with the real time.
- **`--tls-generate` names the folder it refuses.** The path of the data directory must not go through a link, for example `/tmp` on a Mac. The error now shows that path and the real one to use.
- **`/clock` refuses a repeated `at` or `by`.** Azbus used the last one.
- **`TimeToLive` over HTTP keeps fractions of a second.** A message with less than a second to live showed `0`, and sending that header on failed with `400`.

## [0.2.0] - 2026-12-24

**This version upgrades your data directory, and older versions can't open it afterwards.** Copy the directory first if you may need to go back.

Upgrade if receiving is slow, or if sending gets slower as a queue fills. It also adds a setting for messages of up to 100 MB. Upgrade too if you send messages over HTTP with `BrokerProperties`, or use `--test-clock`.

### What may break

- **There is no way back for an upgraded data directory.** Before you start 0.2.0 with `--location`, stop Azbus and copy the whole directory. If you start 0.1.5 or older with an upgraded directory, it stops and says that the data was written by a newer Azbus. Nothing changes for `--in-memory`.
- **Azbus now answers `400` to a value in `BrokerProperties` that it can't use,** and names the property. It used to ignore the value and accept the message. Examples are a number as `MessageId`, or `0` or text as `TimeToLive`.
- **Azbus now answers `400` to a batch over HTTP** (`Content-Type: application/vnd.microsoft.servicebus.json`). It used to store the whole batch as one message.
- **Rust code:** `ServerOptions` and `NewMessage` have a new field. `AmqpMessage::decode_transfer_payload`, `amqp_to_new_message` and `broker_to_amqp_message` take their input by value.

### Added

- **A setting for the largest message:** `--max-message-size-kb` or `AZBUS_MAX_MESSAGE_SIZE_KB`, up to 102400 (100 MB) as in Azure Service Bus Premium. The default stays 256 KB. Large messages need memory: with the data on disk about their own size while they are sent or received, and twice that with `--in-memory`. See the README for measurements ([#40](https://github.com/monk-eee/azbus/issues/40)).
- **`--test-clock` can be moved while Azbus runs,** through `/clock` on the admin port. An `azuniverse` host passes on changes of its own clock. Until now, the flag only set the time at the start, although the README said otherwise.

### Fixes

- **`ScheduledEnqueueTimeUtc` works over HTTP.** Azbus ignored it and delivered the message at once.
- **Messages received over HTTP now show** `ScheduledEnqueueTimeUtc`, `PartitionKey` and `ReplyToSessionId`.
- **Receiving many messages at once is much faster.** After every 32 messages, Azbus waited up to 250 ms unless the client sent something. A client that asked for many messages and settled them later got only about 128 a second. In our test it's now about 30,000.
- **Sending stays fast when a queue fills up.** For every message, Azbus used to add up the sizes of all messages in the queue. With 30,000 messages waiting, one send took 3 ms, and now takes less than 0.1 ms.
- **A large message no longer holds up small ones,** neither in the store nor on the same connection.
- **A large message that can't be read no longer takes others with it.** Azbus skips it and writes a warning to the log.
- **A large message in receive-and-delete mode is deleted only after it was read.** If Azbus stops in between, it's delivered again instead of being lost.
- Uses azuniverse 0.3.7. A slow read from the store no longer makes others wait.

## [0.1.5] - 2026-12-24

**Upgrade if you use the Python SDK, version 7.14.0 to 7.14.3.** Those versions couldn't connect to Azbus at all ([#42](https://github.com/monk-eee/azbus/issues/42)). Upgrade too if you use TLS, or receive thousands of messages in JavaScript before you settle them.

### What may break

- **Azbus stops if it can't open the file for `--log-file`,** and says why. It used to run without a log.
- **Rust code** that used `TlsListener`, `TlsConnection` or `accept_amqp_tls` from `azbus::tls` must use `azuniverse_runtime::TlsListener` instead.

### Fixes

- **The Python SDK works from version 7.14.0.** Azbus used to work only with 7.15.0.
- **A client that connects over TLS and sends nothing no longer holds up others.** HTTPS and WebSocket clients could wait up to 10 seconds.
- **JavaScript connections no longer break at 2,048 unsettled messages.** Azbus now pauses at that point and continues when the client settles some, also in the middle of a large message. To hold more at once, use more than one receiver ([#39](https://github.com/monk-eee/azbus/issues/39)).
- **Azbus keeps answering when nothing reads its log.** A script that started Azbus with a pipe for standard error and never read it could stop it for good. Log lines that nobody takes are now dropped and counted.
- **A receiver that lowers its credit no longer gets every message in the queue** when more are already on the way than it now wants.
- Uses azuniverse 0.3.6.

## [0.1.4] - 2026-12-23

**Everyone should upgrade.** This release fixes a security problem that affects Azbus even when it only listens on `127.0.0.1`, and faults that could lose large messages.

### What may break

- **Other host names need a setting.** Local names, IP addresses, single names such as a Compose service, and names ending in `.localhost`, `.internal`, `.local`, `.invalid`, `.test` or `.servicebus.windows.net` work as before. For any other name with a dot, such as `bus.example.com`, a Kubernetes `azbus.my-namespace` or a Docker `container.network`, add `--allow-host NAME` or set `AZBUS_ALLOW_HOST`.
- **Web apps that call Azbus from the browser need a setting.** Add `--allow-origin ORIGIN`, for example `http://localhost:3000`, or set `AZBUS_ALLOW_ORIGIN`.
- **The admin port (`10042`) has its own list.** On `127.0.0.1` it answers only to `localhost` and loopback addresses. In a container it also answers to IP addresses, single names and the private endings above. For other names, add `--allow-admin-host NAME` or set `AZBUS_ALLOW_ADMIN_HOST`. `/healthz` and `/readyz` still answer to any name.
- **Messages above 256 KB are refused over AMQP**, with the same error as Azure Service Bus Standard. Azbus used to accept them.
- **Rust code** that builds `ServerOptions`, `HttpState` or `azbus_amqp::Transfer` must add the new fields.

### Security

- The HTTP and WebSocket port (`10041`) and the admin port (`10042`) refuse requests from other websites with `403`. AMQP on port `10040` is unchanged.

### Large messages

Azbus 0.1.0 to 0.1.3 could mishandle large messages, mostly above about 64 KB ([#37](https://github.com/monk-eee/azbus/issues/37)):

- **Normal sends could fail with an error, and the message wasn't stored.** This happened when another queue was busy, or when a client sent large messages on two links of one session.
- **Fire-and-forget sends could be lost without an error.**
- **In rare cases, part of a message could be stored as another message.**
- **.NET couldn't receive messages above about 64 KB.** In receive-and-delete mode, the message could already be gone.
- **Sending many large messages stopped.** In a test with .NET, it stopped after 512 messages of 250 KB on one sender, and after 682 of 150 KB.

All of these are fixed. A send that the client cancels partway is no longer stored either.

### Other fixes

- **WebSockets work with the official .NET, Python, JavaScript and Java SDKs.** Connections from .NET, Python and JavaScript used to fail, and large messages in both directions at once could hang any WebSocket connection.
- **The Python SDK no longer hangs when Azbus rejects a message.**
- **Connections end cleanly.** Azbus now answers when a client closes a WebSocket, and tells TLS clients when it ends a connection. Clients could see a finished connection as a broken one, and Java programs that used WebSockets kept running at full CPU after they closed their client.
- **No more occasional 40 ms delays** on HTTPS and WebSocket connections on Linux.
- **Linux binaries are built on Debian 12** and need glibc 2.36 or later.
- **Container image:** this is the first release that publishes `ghcr.io/monk-eee/azbus`, for amd64 and arm64. The README had sent people to it before it existed.

### Known limits

- With TLS on, new connections to port `10041` are accepted one at a time. A client that connects and sends nothing can hold up others for up to 10 seconds. AMQP over TLS on port `10040` isn't affected.
- Azbus doesn't wait when a client's session window is full, so a client that holds thousands of unsettled messages on one session can get an error ([#39](https://github.com/monk-eee/azbus/issues/39)).
- The 256 KB message limit can't be changed yet ([#40](https://github.com/monk-eee/azbus/issues/40)).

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
