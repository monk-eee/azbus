# Onboarding to Azbus

Azbus is the Azure Service Bus emulator in the [Azuniverse](https://github.com/monk-eee/azuniverse) family.

## Mental model

1. **Azuniverse handles process plumbing:** CLI skeleton, `arty` runtime bootstrap,
   admin HTTP server, `TestClock`, SQLite WAL writer/reader pool, fault injection,
   seeding, local CA/TLS, and Entra ID token validation.
2. **Azbus handles Service Bus semantics across two crates:**
   - [azbus-amqp](crates/azbus-amqp): zero-dependency sans-I/O AMQP 1.0 type codec, framing, SASL (`MSSBCBS`/`PLAIN`/`ANONYMOUS`), `$cbs`, `$management`, and `0x80013700` batches.
   - [azbus](crates/azbus): the `azbus` library and CLI binary containing `wire`, `filter`, `store` (SQLite WAL over `azuniverse-store`), `amqp_conn`, and `cli`, serving AMQP (`10040`), HTTP/AtomPub/WebSockets (`10041`), and Azuniverse admin (`10042`).

## First run

```sh
cargo test --locked --workspace --all-features
cargo run --locked -p azbus --bin azbus -- serve --in-memory --queue orders
```

See [docs/specs/azbus.md](docs/specs/azbus.md) for the milestone roadmap and
[docs/adr.d/README.md](docs/adr.d/README.md) for the architectural decisions.
