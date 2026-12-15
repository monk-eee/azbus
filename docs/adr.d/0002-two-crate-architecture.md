# ADR-0002: Build Azbus as two crates (`azbus-amqp` and `azbus`) on Azuniverse

- **Status:** Accepted

## Context

Azuniverse (`0.2.1`) provides shared process plumbing (`azuniverse-runtime`), deterministic time (`azuniverse-clock`), SQLite WAL storage (`azuniverse-store`), fault injection, seeding, local TLS/CA, identity, request tracing, discovery, and events.

Splitting Service Bus prematurely into five micro-crates adds manifest, README, license, and version-pinning ceremony before any second consumer exists for wire, filter, or store modules. By contrast, the AMQP 1.0 codec is a real compile-time boundary: keeping it a pure `std`-only, zero-`tokio`, zero-`unsafe` sans-I/O crate makes it cleanly fuzzable and reusable across future AMQP products (such as Event Hubs).

## Decision and scope

Azbus is organized as a two-crate Cargo workspace with dependencies pointing strictly downward:

1. `azbus-amqp` — Zero-dependency (`std`-only), sans-I/O, zero-`unsafe` AMQP 1.0 codec (Part 1 type system, Part 2 frames and performatives, Part 3 messaging sections and `0x80013700` batches, Part 4 transactions, Part 5 SASL `MSSBCBS`/`PLAIN`/`ANONYMOUS`, and `$cbs`/`$management` helpers).
2. `azbus` — Single Service Bus library and `azbus` CLI binary crate containing cohesive internal modules (`wire`, `filter`, `store`, `amqp_conn`, `cli`) built directly on published `azuniverse-*` (`=0.2.1`) crates without thin pass-through wrappers.

Additional crates are extracted only when a demonstrated external consumer or compile-time boundary justifies them. All `azuniverse-*` dependencies are exact published crates.io pins (`=0.2.1`); never git dependencies.

## Alternatives and consequences

- **Five-crate workspace (`wire`/`amqp`/`filter`/`store`/`server`):** Rejected at `v0.1.0`; premature ceremony when `wire` and `filter` are a few hundred lines with a single consumer.
- **Single monolithic crate:** Rejected; keeping `azbus-amqp` isolated enforces zero `tokio`/I/O dependencies at compile time and preserves clean reuse for future AMQP products.
- **Embed Service Bus inside `azuniverse`:** Rejected; violates Azuniverse's non-negotiable rule that the platform contains zero Azure service semantics.

## Verification criteria

- `cargo metadata --locked --no-deps --format-version 1` confirms exactly two workspace crates (`azbus-amqp` with zero normal dependencies, and `azbus` pinning `azuniverse-*` to `=0.2.1`).
- `uv run scripts/audit-packages.py` exits `0`.

## Rollout and rollback

Established in the initial workspace scaffold. Modules inside `azbus` can be promoted to standalone crates via a superseding ADR if a real boundary emerges.
