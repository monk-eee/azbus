# Official Azure Service Bus SDK matrix probes

These probes verify unmodified official Azure Service Bus SDK clients across
five languages (`.NET`, `Python`, `JavaScript`, `Java`, and `Go`) against a
compiled `azbus` binary using the standard `UseDevelopmentEmulator=true`
connection string and `--seed` startup configuration.

## Covered `v0.1.0` contract (every SDK row)

1. SASL `MSSBCBS` / `PLAIN` / `ANONYMOUS` handshake and `$cbs` `put-token` negotiation.
2. Single message send with system + custom `ApplicationProperties` and Service Bus batch send (`0x80013700`).
3. `$management` `peek-message`, `renew-lock`, `defer` + `receive-by-sequence-number`, `schedule-message`, and `cancel-scheduled-message`.
4. `PeekLock` receive, `complete`, `dead-letter` (with reason + description), and `$deadletterqueue` receive.

## WebSocket contract (every SDK row)

`--websocket` starts Azbus with `--tls-generate` and sends, receives and completes one message with the SDK's
AMQP-over-WebSocket transport on the HTTP port. The runner passes the generated CA through `SSL_CERT_FILE`,
`NODE_EXTRA_CA_CERTS`, `connection_verify` (Python) or a Java trust store (needs `JAVA_HOME`). .NET and Go
read `SSL_CERT_FILE` on Linux only.

## Running locally

Build `azbus`, then run any SDK row through [run_sdk.py](run_sdk.py) (stdlib-only Python):

```sh
cargo build --locked -p azbus --bin azbus
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk dotnet
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk python --python /path/to/venv/bin/python
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk js
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk go
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk java
python tests/sdk/run_sdk.py --azbus target/debug/azbus --sdk js --websocket
```

For JavaScript, run `npm install` inside `tests/sdk/js` first. For Python, install `azure-servicebus>=7.14.0` and `websocket-client` inside a virtualenv.

CI runs all five rows automatically in [sdk-matrix.yml](../../.github/workflows/sdk-matrix.yml).
