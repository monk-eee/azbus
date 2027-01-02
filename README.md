# Azbus

<p align="center">
  <img src="assets/azbus_logo.jpg" alt="Azbus logo" width="360">
</p>

[![CI](https://github.com/monk-eee/azbus/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/monk-eee/azbus/actions/workflows/ci.yml)
[![Release](https://github.com/monk-eee/azbus/actions/workflows/release.yml/badge.svg?event=push)](https://github.com/monk-eee/azbus/actions/workflows/release.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](LICENSE-MIT)

**A single-binary Rust Azure Service Bus emulator built on [Azuniverse](https://github.com/monk-eee/azuniverse).**

Run official Azure Service Bus SDKs (.NET, Python, JavaScript, Java, and Go) locally over AMQP 1.0 without Docker or SQL Server containers. Azbus runs completely standalone without an Azuniverse host process, and covers queues, topics, subscriptions, SQL-92 filters and actions, `$management` operations, sessions, duplicate detection, local transactions, AtomPub Administration REST, AMQP-over-WebSockets, TLS, and dual SAS/Entra ID authentication — backed by SQLite WAL and an injectable test clock.

[Standalone usage](#standalone-usage) | [Interoperability & Azuniverse](#interoperability-with-azuniverse) | [GitHub Actions & Azure DevOps CI](#use-in-ci-github-actions--azure-devops) | [Default ports](#default-ports) | [Status](#status) | [Project docs](#project-docs)

> Personal open-source project. Not affiliated with, endorsed by, or supported by Microsoft. "Azure" and "Azure Service Bus" are used only to describe wire compatibility. **Never put production secrets, real SAS keys, or sensitive payloads into Azbus.**

## Status

**[`v0.3.0`](https://github.com/monk-eee/azbus/releases/tag/v0.3.0) published (`azbus-amqp` and `azbus` on [crates.io](https://crates.io/crates/azbus), Homebrew `monk-eee/tap/azbus`, the `ghcr.io/monk-eee/azbus` container image for amd64 and arm64, and 6 signed native binaries on GitHub Releases).**
The source workspace (`azbus-amqp` and `azbus`) uses published `azuniverse-*` `=0.4.0` crates and the Microsoft Oxidizer/`arty` runtime. The SDK matrix exercises all five official Azure Service Bus SDKs (`.NET`, `Python`, `JavaScript`, `Java`, and `Go`) over `127.0.0.1:10040` (`UseDevelopmentEmulator=true`):

- **Queues & `$management`**: SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, single & `0x80013700` batch send, `PeekLock`/`ReceiveAndDelete`, `Complete`/`Abandon`/`DeadLetter`, `$deadletterqueue`, `peek-message`, `renew-lock`, `update-disposition`, `defer` + `receive-by-sequence-number`, `schedule-message`/`cancel-scheduled-message`, SQLite WAL persistence with `TestClock`, idempotent `--seed azbus.toml`, sanitized AMQP wire cassettes (`--record-dir`), and `status`/`doctor`/`reset --yes`/`env` CLI commands.
- **Topics, Subscriptions & SQL-92**: Atomic topic fan-out, bounded SQL-92 filter & rule action engine (`SET`/`REMOVE`), correlation filters, `$management` rule CRUD (`enumerate-rules`/`add-rule`/`remove-rule`), and 4-hop `ForwardTo` / `ForwardDeadLetteredMessagesTo` with `$transferdeadletterqueue` loop protection.
- **Sessions, Dedup & Transactions**: Clock-driven duplicate detection windows, exclusive message session locks (`com.microsoft:session-filter`, `com.microsoft:locked-until-utc`, `get/set-session-state`, `renew-session-lock`, `get-message-sessions`), and AMQP 1.0 Part 4 `$coordinator` local + cross-entity send-via transactions (`Declare`/`Discharge`, `com.microsoft:transfer-destination-address`, staged atomic commit/rollback, verified with live `.NET` `TransactionScope` + `EnableCrossEntityTransactions`).
- **AtomPub, HTTP REST, WebSockets, TLS, Auth & `Config.json`**: Port `10041` served on `arty` via `azuniverse-runtime::serve_arty` with AtomPub XML CRUD (`/$namespaceinfo`, `/$Resources/Queues`, `/$Resources/Topics`, queues, topics, subscriptions, rules, live `CountDetails`, verified with live `.NET` `ServiceBusAdministrationClient`), HTTP Data Plane REST (`POST /messages`, `POST`/`DELETE /messages/head`, complete/unlock/renew), AMQP-over-WebSockets (`/$servicebus/websocket`, subprotocol `amqp`), `--tls-generate` / `--tls-cert/--tls-key` / `--tls-pfx` via `azuniverse-tls` for AMQPS & HTTPS/WSS, dual SAS HMAC-SHA256 + Entra ID JWKS / `--managed-identity` / `--authz roles` via `azuniverse-identity`, and `--import-ms-config <Config.json>`.
- **Conformance, Events, Quotas, Lifecycle, Benchmarks & Host Integration**: Canonical conformance manifest ([`crates/azbus/conformance/servicebus.json`](crates/azbus/conformance/servicebus.json), which rates 19 operations: 8 `exact`, 11 `compatible`, 0 `known-difference` and 0 `unsupported`) exported via `azbus conformance export --format json|markdown`, opt-in `--events-endpoint` Event Grid delivery (`Microsoft.ServiceBus.ActiveMessagesAvailableWithNoListeners` and `Microsoft.ServiceBus.DeadletterMessagesAvailableWithNoListeners`) via `azuniverse-events`, `MaxSizeInMegabytes` (`QuotaExceeded`) enforcement, clock-driven `AutoDeleteOnIdle` entity lifecycle sweeps, `azuniverse-bench` load/latency benchmark (`cargo run --release --locked -p azbus --example bench`), and `azuniverse up --with azbus` orchestration (`--shutdown-on-stdin-eof` + `AZUNIVERSE_ADMIN_URL` discovery registration).

## Standalone usage

### Install and start

```sh
# Homebrew (macOS & Linux)
brew install monk-eee/tap/azbus

# Or crates.io
cargo install azbus --locked

# Start standalone with an initial queue (AMQP :10040, HTTP/AtomPub :10041, Admin :10042)
azbus serve --in-memory --queue orders
```

Or use the container image, for amd64 and arm64:

```sh
docker run --rm \
  -p 127.0.0.1:10040:10040 -p 127.0.0.1:10041:10041 \
  ghcr.io/monk-eee/azbus:latest \
  serve --bind 0.0.0.0 --in-memory --queue orders
```

Or run from source:

```sh
cargo run --locked -p azbus --bin azbus -- serve --in-memory --queue orders
```

Check what you installed. CI runs these against the build and compares the output ([CONTRIBUTING](CONTRIBUTING.md#replaying-documented-commands)):

<!-- replay -->
```console
$ azbus --version
azbus [version]
```

<!-- replay -->
```console
$ azbus --help
Local Azure Service Bus emulator built on Azuniverse

Usage: azbus [OPTIONS] <COMMAND>

Commands:
  serve        Run the Azbus AMQP 1.0 and admin servers
  status       Check the status of a running Azbus instance via its admin port
  doctor       Inspect the local data directory and SQLite schema version
  reset        Remove the Azbus SQLite database files under `--location` (requires `--yes`)
  env          Print ready-to-use local Service Bus environment variables
  conformance  Export the canonical Azbus Service Bus conformance manifest (`json` or `markdown`)
  help         Print this message or the help of the given subcommand(s)

Options:
...
```

`serve` prints its three listeners and the connection string. The admin token's location goes to the log on standard error, and `/readyz` and `/healthz` on the admin port need no token:

<!-- replay -->
```console
$ azbus serve --in-memory --queue orders &
Azbus listening — AMQP 1.0: 127.0.0.1:10040, AtomPub/WS: http://127.0.0.1:10041, Admin: http://127.0.0.1:10042
Connection string: Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
$ curl -s http://127.0.0.1:10042/readyz
ready
$ curl -s http://127.0.0.1:10042/healthz
ok
```

### Connect an SDK and verify

Connect with any official Azure Service Bus SDK using the standard development-emulator connection string:

```text
Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Check readiness and AtomPub entity metadata:

```sh
curl --noproxy 127.0.0.1 --fail http://127.0.0.1:10042/readyz
curl --noproxy 127.0.0.1 --fail 'http://127.0.0.1:10041/orders?api-version=2021-05'
```

For durable state, pass `--location ./data`. Stop Azbus and copy that directory before you upgrade to a new version: 0.2.0 changes its format, and older versions can't open it afterwards. To seed queues, topics, subscriptions, and SQL-92 rules declaratively, pass `--seed azbus.toml` (or `--import-ms-config Config.json` to reuse an existing Microsoft Service Bus emulator config).

## Interoperability with Azuniverse

Azbus is part of the **[Azuniverse](https://github.com/monk-eee/azuniverse)** `az*` family and composes with the other emulators over standard Azure protocols:

- **Entra ID RS256 OAuth + RBAC with [Azguard](https://github.com/monk-eee/azguard):** Point Azbus at Azguard's live JWKS URL so Service Bus SDKs using `DefaultAzureCredential` authenticate with RS256 tokens and auto-refresh across key rotations:

```sh
azbus serve --in-memory --queue orders \
  --auth jwks --authz roles \
  --jwks-url http://127.0.0.1:10050/contoso.local/discovery/v2.0/keys \
  --jwks-issuer http://127.0.0.1:10050/<tenant-id>/ \
  --jwks-issuer http://127.0.0.1:10050/<tenant-id>/v2.0 \
  --jwks-audience <servicebus-audience>
```

- **Supervision & Workbench UI with [Azuniverse](https://github.com/monk-eee/azuniverse):** Run `azuniverse up --with azbus --in-memory` with an Azuniverse 0.4 host to register Azbus with the Workbench Service Bus Explorer (`http://127.0.0.1:10010/ui`). When launching Azbus separately, set `AZUNIVERSE_ADMIN_URL=http://127.0.0.1:10010` and either `AZUNIVERSE_ADMIN_TOKEN_FILE` (the host's private token file) or `AZUNIVERSE_ADMIN_TOKEN`; without one of them, Azbus skips registration. These settings authenticate registration to the host; they don't set Azbus's own admin token.
- **One-command multi-service stack:** Run Azbus alongside the other family emulators using the [Azuniverse local stack guide](https://github.com/monk-eee/azuniverse/blob/main/docs/local-stack.md).
- **Event Grid webhooks:** Pass `--events-endpoint http://127.0.0.1:<port>/events` to emit standard Event Grid notifications when active or dead-letter messages accumulate with no listeners.

| Product | Azure service | Default ports | Latest release |
| --- | --- | --- | --- |
| **[Azuniverse](https://github.com/monk-eee/azuniverse)** | Optional shared host, local CA, `TestClock` fan-out & Workbench `/ui` | `10010` admin/UI, `10011` identity | [latest](https://github.com/monk-eee/azuniverse/releases/latest) |
| **[Azuifer](https://github.com/monk-eee/azuifer)** | Azure Storage (Blob, Queue, Table, DFS, Files) | `10000`–`10004` data, `10005` admin | [latest](https://github.com/monk-eee/azuifer/releases/latest) |
| **[Azcipher](https://github.com/monk-eee/azcipher)** | Azure Key Vault (Secrets, Keys, Certificates) | `10020` HTTPS, `10021` admin | [latest](https://github.com/monk-eee/azcipher/releases/latest) |
| **Azbus** *(this repo)* | Azure Service Bus (AMQP 1.0, AtomPub, WebSockets) | `10040` AMQP, `10041` HTTP, `10042` admin | [latest](https://github.com/monk-eee/azbus/releases/latest) |
| **[Azguard](https://github.com/monk-eee/azguard)** | Microsoft Entra ID (OIDC, OAuth 2.0, Managed Identity, MISE) | `10050` OIDC, `10051` admin | [latest](https://github.com/monk-eee/azguard/releases/latest) |
| **[Azcrate](https://github.com/monk-eee/azcrate)** | Azure Container Registry (OCI v2 & `/acr/v1/*`) | `10060` HTTPS, `10061` admin | [latest](https://github.com/monk-eee/azcrate/releases/latest) |
| **[Azforge](https://github.com/monk-eee/azforge)** | GitHub and Azure Repos (Git and REST) | `10070` HTTP, `10071` admin | [latest](https://github.com/monk-eee/azforge/releases/latest) |
| **[Azredit](https://github.com/monk-eee/azredit)** | Azure Cache for Redis (Redis 6.0.20 with Entra sign-in; container `ghcr.io/monk-eee/azredit`) | `6380` TLS | [latest](https://github.com/monk-eee/azredit/releases/latest) |

## Use in CI (GitHub Actions & Azure DevOps)

### GitHub Actions

Download the release binary and run it next to your tests:

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Start Azbus
        run: |
          curl -fsSL https://github.com/monk-eee/azbus/releases/download/v0.3.0/azbus-0.3.0-x86_64-unknown-linux-gnu.tar.gz | tar -xz -C "$RUNNER_TEMP" azbus
          "$RUNNER_TEMP/azbus" serve --in-memory --queue orders &
          curl --noproxy 127.0.0.1 --fail --retry 15 --retry-connrefused http://127.0.0.1:10042/readyz
      - name: Run integration tests
        env:
          SERVICEBUS_CONNECTION_STRING: "Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
        run: dotnet test
```

### Azure DevOps Pipelines

Do the same on Microsoft-hosted Ubuntu agents (`azure-pipelines.yml`). Azbus and the tests share one step, so Azbus runs for as long as the tests do:

```yaml
trigger:
  - main

pool:
  vmImage: ubuntu-latest

steps:
  - script: |
      set -e
      curl -fsSL https://github.com/monk-eee/azbus/releases/download/v0.3.0/azbus-0.3.0-x86_64-unknown-linux-gnu.tar.gz | tar -xz -C "$(Agent.TempDirectory)" azbus
      "$(Agent.TempDirectory)/azbus" serve --in-memory --queue orders &
      trap 'kill %1' EXIT
      curl --noproxy 127.0.0.1 --fail --retry 15 --retry-connrefused http://127.0.0.1:10042/readyz
      dotnet test
    displayName: Run Service Bus integration tests
    env:
      SERVICEBUS_CONNECTION_STRING: "Endpoint=sb://127.0.0.1:10040;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
```

## Default ports

Every port can be overridden via CLI flags (`--amqp-port`, `--http-port`, `--admin-port`).

| Port | Role |
| --- | --- |
| `10040` | AMQP 1.0 TCP listener (plaintext for `UseDevelopmentEmulator=true`, AMQPS when TLS is enabled) |
| `10041` | HTTP/HTTPS listener (AtomPub Administration REST, HTTP Data Plane, AMQP-over-WebSockets) |
| `10042` | Azuniverse admin server (`/healthz`, `/readyz`, `/status`, `/admin/peek/<entity>`, `/clock` with `--test-clock`, `/faults` with `--fault-injection`) |

## Host names and web apps

The HTTP and WebSocket listener (`10041`) refuses requests from other websites with `403`. The check runs before authentication, so it applies in every `--auth` mode. AMQP on `10040` doesn't use HTTP and isn't affected.

| How you reach Azbus | What to set |
| --- | --- |
| `localhost`, any IP address, a single name such as the Compose service `azbus`, `host.docker.internal`, `host.containers.internal`, or a name ending in `.localhost`, `.internal`, `.local`, `.invalid`, `.test` or `.servicebus.windows.net` | Nothing. Any port works, so you can publish `10041` on another port. |
| Another name with a dot, such as `bus.example.com`, a Kubernetes `azbus.my-namespace` or a Docker `container.network` | `--allow-host bus.example.com` |
| A web app in the browser, such as one served from `http://localhost:3000` | `--allow-origin http://localhost:3000` |

The admin port (`10042`) has the same check with its own list, `--allow-admin-host` or `AZBUS_ALLOW_ADMIN_HOST`. When Azbus listens only on `127.0.0.1`, the admin port answers only to `localhost` and loopback addresses. `/healthz` and `/readyz` answer to any name.

Repeat a flag for each value, or use the comma-separated environment variables `AZBUS_ALLOW_HOST` and `AZBUS_ALLOW_ORIGIN`. Flags and variables add up. Values are exact: no wildcards, no port in a host name, and `null` is never accepted as an origin.

Only add names and web apps you trust. They get the same access as any local program. `--allow-origin` lets a web app open the WebSocket endpoint. Azbus doesn't send CORS headers, so browsers still block web apps from reading its HTTP responses.

### Admin access

With the 0.4.0 platform, only `/healthz` and `/readyz` work without credentials. Send `Authorization: Bearer <admin token>` to the other endpoints on `10042`. This is separate from authentication for AMQP, WebSockets and Azure REST on the data ports.

Azbus generates a private `admin-token` file in the data directory, or in a private temporary directory with `--in-memory`. The startup log gives the path, not the token. To supply your own token, set `AZBUS_ADMIN_TOKEN_FILE` (or `--admin-token-file`) to a private file, or set `AZBUS_ADMIN_TOKEN` instead. `azbus status` reads the token from the same data directory or configured source. For an in-memory server, pass its logged file path with `azbus status --admin-token-file <path>`. Use `azbus status --ready` for a credential-free readiness check.

Even when `--bind` exposes the data listeners, the admin listener stays on loopback by default. This includes containers, where the image checks readiness from inside. Only if you need to reach admin from outside the container, explicitly choose `--admin-bind same` and publish `10042` to a trusted interface.

### AMQP over WebSocket

Every official SDK can use `AmqpWebSockets` (or its equivalent) on port `10041`. The SDKs use `wss://`, so start Azbus with `--tls-generate` and trust the CA file it prints. The JavaScript SDK takes the port from `Endpoint`, Go connects in your `NewWebSocketConn` function, and the others take a custom endpoint address such as `https://localhost:10041`. See the [SDK probes](tests/sdk) for a working example in each language.

In a browser, the JavaScript SDK always uses WebSockets, and the browser adds the page's own `Origin`. Allow that page, for example with `--allow-origin http://localhost:3000`, and trust the CA in the browser or operating system. The Python SDK sends the Azbus address as its `Origin`, so it needs no setting. Neither do the other SDKs outside a browser.

## Moving time in tests

With `--test-clock` you can test scheduled messages, expiry and locks without waiting. The clock starts at the current time, or stands still at a time you give, such as `--test-clock=2030-01-01T00:00:00Z`. Azbus then has to listen on a loopback address.

```sh
azbus serve --in-memory --queue orders --test-clock

# From another shell, set token_file to the admin-token path reported at startup.
printf 'Authorization: Bearer %s\n' "$(cat "$token_file")" |
  curl --noproxy 127.0.0.1 --fail --header @- -X POST 'http://127.0.0.1:10042/clock/advance?by=PT1H'
```

| Request to the admin port | Effect |
| --- | --- |
| `GET /clock` | Shows the time |
| `POST /clock/advance?by=PT1H` | Moves it forward. Also takes days (`P1D`), minutes (`PT5M`) and seconds (`PT30S`). |
| `POST /clock/set?at=2030-01-01T00:00:00Z` | Sets it, forward or back |
| `POST /clock/freeze`, `POST /clock/resume` | Stops it, or lets it run again |

Each request answers with the new time as JSON. A waiting receiver gets a message that has become due within about a quarter of a second.

If you move the clock back, what has already happened stays: expired messages don't return, and a scheduled message that has arrived stays available. Everything else keeps its own time. A lock that runs out at 15:00 still runs out at 15:00, so it lasts longer.

If sign-in is on, tokens are checked against this clock too, so they can expire when you move it. An `azuniverse` host that Azbus is registered with passes on changes of its own clock.

## Message properties over HTTP

A send to `POST /<entity>/messages` takes these names in the `BrokerProperties` header: `MessageId`, `CorrelationId`, `SessionId`, `PartitionKey`, `Label`, `To`, `ReplyTo`, `ReplyToSessionId`, `ContentType`, `TimeToLive` (in seconds) and `ScheduledEnqueueTimeUtc`, for example `"Sun, 06 Nov 2033 08:49:37 GMT"` or `"2033-11-06T08:49:37Z"`. They work as over AMQP. Azbus answers `400` to a value it can't use and names the property.

- **Other names have no effect,** as in Azure. That includes the ones only the server sets, such as `SequenceNumber`, and also misspelled ones. `ViaPartitionKey` and `ForcePersistence` have no effect in Azbus either.
- **Custom headers are always stored as text.** Azure turns unquoted numbers, `true` and `false` into typed values.
- **Batches over HTTP aren't supported.** Azbus answers `400` to `Content-Type: application/vnd.microsoft.servicebus.json`. Send one message per request, or use an SDK.

## Many unsettled messages

A receiver of the JavaScript SDK holds at most 2,048 messages that it hasn't settled. That limit is in the SDK's AMQP library, not in Azbus. Azbus pauses there and sends more when the receiver settles some. To hold more at once, use more than one receiver. The .NET and Python SDKs held 6,000 in our tests.

## Larger messages

Azbus accepts AMQP messages and batches of up to 256 KB, like Azure Service Bus Standard. To test with the larger messages of Premium, raise the limit to up to 100 MB:

```sh
azbus serve --in-memory --queue orders --max-message-size-kb 102400
```

`AZBUS_MAX_MESSAGE_SIZE_KB` does the same. The limit applies to the whole server. Sends over HTTP stay limited to 4 MB.

Large messages need memory. This is how much more Azbus needed on Linux, at most, while messages were sent or received:

| Messages at once | Data on disk (`--location`) | In memory (`--in-memory`) |
| --- | --- | --- |
| 1 of 10 MB | 20 MB | 30 MB |
| 1 of 100 MB | 110 MB | 220 MB |
| 4 of 100 MB | 420 MB | 840 MB |

So plan for about the size of all messages that are on their way at once, and twice that with `--in-memory`, which also keeps every waiting message in memory. Azbus doesn't limit how many clients send at once.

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
| [Product specification](docs/specs/azbus.md) | Functional scope, AMQP/AtomPub/SQL-92 design, schema, and port contract |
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
