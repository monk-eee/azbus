# Live-Azure Differential Conformance Harness

Compares observable Azure Service Bus wire behavior between a disposable live
Azure Service Bus Standard namespace and local `azbus` across 12 scenarios
using the official `.NET` `Azure.Messaging.ServiceBus` SDK (`probe.cs`).

Ordinary CI stays **100% offline** (running `--mode local` and unit tests only).
Never commit connection strings, SAS keys, JWTs, or unsanitized Azure captures.

## Run offline against local Azbus

```sh
cargo build --locked -p azbus --bin azbus
uv run tests/differential/run_diff.py --mode local --azbus target/debug/azbus
```

## Run live differential comparison against disposable Azure Service Bus

Provision a disposable Azure Service Bus Standard namespace matching the entity
topology in `SEED_TOML` (`orders`, `orders-out`, `dedup-orders`, `session-orders`,
`events` with subscriptions `all` and `urgent` + rule `urgent-apac`), set
`AZBUS_AZURE_CONN` in your shell environment, and run:

```sh
export AZBUS_AZURE_CONN="Endpoint=sb://<disposable>.servicebus.windows.net/;SharedAccessKeyName=...;SharedAccessKey=..."
uv run tests/differential/run_diff.py --mode compare --azbus target/debug/azbus --out /tmp/azbus-diff
```

`sanitize.py` redacts namespace hostnames, SAS keys/signatures, JWTs, UUIDs,
timestamps, and volatile sequence numbers before any report file is written and
aborts if any forbidden pattern survives.

## Archived live Azure evidence

Sanitized live Azure Service Bus Standard recordings are archived under
[`evidence/`](evidence/):

- [`evidence/differential-report.json`](evidence/differential-report.json) and
  [`evidence/differential-report.md`](evidence/differential-report.md) — **12/12 `exact`, 0 mismatch**
  captured against a disposable Azure Service Bus Standard namespace using `probe.cs`.
- [`evidence/azure-atompub-http.json`](evidence/azure-atompub-http.json) — sanitized live Azure
  AtomPub XML (`/$namespaceinfo`, `GET /orders`, missing-entity `GET`, subscription rules) and
  HTTP Data Plane (`POST /messages`, `DELETE /messages/head` `200`/`204`) wire shapes.

## Promoting entries to `exact`

Only promote an operation in
[`crates/azbus/conformance/servicebus.json`](../../crates/azbus/conformance/servicebus.json)
from `compatible` to `exact` after `--mode compare` reports `verdict: "exact"`
against live Azure Service Bus and the sanitized `differential-report.json` is
archived as evidence. Any mismatch must either be fixed in `azbus` or recorded
as a `known-difference`.
