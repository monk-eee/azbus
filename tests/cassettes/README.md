# Sanitized AMQP 1.0 wire cassettes

These JSON transcripts record real official Azure Service Bus SDK sessions
against `azbus` using the [ADR-0009](../../docs/adr.d/0009-amqp-wire-cassettes.md)
cassette format and pre-disk sanitizer (`SaslInit` secrets and `$cbs` `put-token`
bodies are redacted before touching disk).

| Cassette | Captured SDK | Connections | What it exercises |
| --- | --- | --- | --- |
| [`dotnet-v010.json`](dotnet-v010.json) | .NET `Azure.Messaging.ServiceBus@7.20.1` | 1 | SASL `MSSBCBS`, `$cbs`, single + `0x80013700` batch, peek, renew-lock, complete, dead-letter, defer + receive-deferred, schedule + cancel, `$deadletterqueue` |
| [`js-v010.json`](js-v010.json) | JavaScript `@azure/service-bus` | 1 | Same full `v0.1.0` contract over `rhea` |
| [`python-v010.json`](python-v010.json) | Python `azure-servicebus 7.15.0` | 5 | Same full `v0.1.0` contract over `pyamqp` (including `amqps://` URI link addresses and empty `Rejected()` settlement echoes) |

## Replaying offline

`cargo test --locked --workspace --all-features` automatically replays every
cassette in this directory through `serve_connection` over in-memory
`tokio::io::duplex` streams and verifies `assert_cassette_sanitized` with zero
network access or external SDK runtimes.

## Re-recording a cassette

```sh
cargo build --locked -p azbus --bin azbus
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk dotnet --record-out tests/cassettes/dotnet-v010.json
```
