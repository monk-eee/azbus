# Working on Azbus

> Azbus implements Azure Service Bus wire and broker semantics on top of
> [Azuniverse](https://github.com/monk-eee/azuniverse) without duplicating
> platform plumbing or adding pass-through wrappers.

Read the [product specification](docs/specs/azbus.md) and the
[ADR index](docs/adr.d/README.md) before changing architecture, wire codecs,
persistence schemas, or authentication boundaries.

## Architecture and boundaries

- Dependencies point strictly downward: `azbus` -> `azbus-amqp` (pure `std`, zero dependencies) and `azbus` -> `azuniverse-*`.
- `azbus-amqp` must stay a pure sans-I/O crate with **zero normal dependencies** (no `tokio`, `axum`, `hyper`, `reqwest`, or `anyhow`). Inside `azbus`, keep `wire`, `filter`, and `store` free of socket/HTTP transport types.
- Call the published `azuniverse-*` crates pinned in [Cargo.toml](Cargo.toml) directly (`azuniverse_runtime::boot`,
  `azuniverse_runtime::exec`, `azuniverse_clock`, `azuniverse_store`, etc.). Do
  not build thin wrapper modules around them.
- Keep `Cargo.toml` on exact published crates.io versions (never git dependencies).

## Rust, Oxidizer, and safety

- Use the toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml), the
  edition and MSRV in [Cargo.toml](Cargo.toml), the committed [lockfile](Cargo.lock),
  and [deny.toml](deny.toml).
- `#![forbid(unsafe_code)]`, `clippy::unwrap_used = "deny"`, and
  `clippy::expect_used = "deny"` outside tests in every crate. Never use
  `panic!()` or `todo!()` on normal execution paths.
- Boot `azbus` with `azuniverse_runtime::boot::block_on_with` (`arty`
  across all cores, 1-thread passive Tokio reactor, `MonitorPolicy::disabled()`
  by default) and dispatch connections with `azuniverse_runtime::exec::spawn_balanced`.
  Never spawn connections on raw `tokio::spawn` or `axum::serve`.
- Bound every AMQP frame size, type recursion depth, SQL-92 AST depth, buffer,
  and channel. Never trust peer-supplied lengths without caps.
- Inject time via `azuniverse-clock` everywhere TTLs, locks, schedules, sessions,
  or dedup windows are evaluated; test exact boundaries without wall-clock sleeps.
- Sanitize SAS keys, SAS tokens, and JWTs before logging or recording.
- Source files at 1,000–1,999 lines are an informational watch band; 2,000+ is a
  hard failure ([audit-file-size.py](scripts/audit-file-size.py)). Split by
  responsibility rather than chasing line counts.

## Local safety and validation

- Bind `127.0.0.1` by default.
- Never check in PowerShell scripts; keep scripts portable Python (stdlib only,
  run via `uv run`).
- Run the full merge gate before finishing:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo deny --all-features --locked check
uv run scripts/audit-docs.py
uv run scripts/audit-file-size.py
uv run scripts/audit-packages.py
uv run scripts/test_audits.py
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for DCO sign-off and PR checklists.
