# ADR-0004: Build Azbus on Microsoft Oxidizer and `arty` via `azuniverse-runtime`

- **Status:** Accepted

## Context

The Azuniverse family standardized on Microsoft Oxidizer and `arty` (`Azuifer ADR-0078`, `Azuniverse ADR-0008`, `Azcipher ADR-0006`). Since `azuniverse-runtime` `0.2.1` already ships the thread-per-core `arty` bootstrap (`boot::block_on_with`), `anyspawn` execution seam (`exec::spawn`, `exec::spawn_balanced`, `exec::spawn_blocking`), Seismograph opt-in control (`MonitorPolicy::disabled()` by default), and `rallocator` re-export, Azbus should call `azuniverse-runtime` directly without duplicating runtime boilerplate or adding pass-through wrappers.

## Decision and scope

- **Allocator:** `crates/azbus/src/main.rs` installs `azuniverse_runtime::rallocator::rallocator!(backend = dynamic, default = system);` under `#![forbid(unsafe_code)]`.
- **Process boot:** `azbus` boots via `azuniverse_runtime::boot::block_on_with` (`WorkersPolicy::all()` in production, 1-thread passive Tokio reactor `<name>-reactor` for OS sockets/timers only, Seismograph monitor disabled by default unless `--seismograph-monitor` is passed).
- **Task execution:** Accepted AMQP and HTTP/WebSocket connections are dispatched round-robin across `arty` workers via `azuniverse_runtime::exec::spawn_balanced`; blocking SQLite/filesystem work runs via `azuniverse_runtime::exec::spawn_blocking` (or `azuniverse-store`'s dedicated writer thread). Never spawn connections with `tokio::spawn` or `axum::serve`.
- **Error handling and privacy:** Use `ohno::AppError` (`app-err`) at CLI/startup seams, strongly typed domain errors in library crates, and `data_privacy::Sensitive` for SAS keys, SAS tokens, and JWTs.
- **Linux release target:** Because `seismograph` calls `libc::backtrace`, Linux binaries target `gnu` (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`) and container images target `mcr.microsoft.com/azurelinux/distroless/base:3.0` (non-root).

## Alternatives and consequences

- **Copy a local `edge/runtime.rs` wrapper around `arty`:** Rejected; `azuniverse-runtime 0.2.1` already exposes the exact `boot` and `exec` APIs, so a local copy would be unnecessary duplication.
- **Use raw `tokio::main`:** Rejected; violates the family Oxidizer/`arty` invariant.

## Verification criteria

- Integration test in `azbus` boots via `azuniverse_runtime::boot::block_on_with`, dispatches AMQP connection handling via `azuniverse_runtime::exec::spawn_balanced`, and asserts the handler thread name starts with `azbus-async-`.
- `cargo deny --all-features --locked check` passes with zero license or source exceptions.

## Rollout and rollback

Implemented in the initial `azbus` scaffold.
