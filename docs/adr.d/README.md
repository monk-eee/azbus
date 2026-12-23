# Architecture decision records

The [product specification](../specs/azbus.md) describes the target. An ADR records why a bounded choice was proposed, what alternatives it rules out, and what falsifiable verification criteria prove the implementation follows it. Start with the [template](template.md).

## Status

A decision remains **Proposed** until reviewed and its implementing change merges, then becomes **Accepted**. A later replacement marks the earlier record **Superseded by ADR-NNNN**. **Rejected** and **Deprecated** retain decisions and their history. Status is not proof that all verification criteria have been met; record missing evidence explicitly.

Number records consecutively from 0001, with no gaps or duplicate numbers. Keep each status identical here and in the record. The [docs audit](../../scripts/audit-docs.py) checks this relationship. Coordinate number reservations when branches proceed in parallel.

| Record | Status |
| --- | --- |
| [ADR-0001: Adopt Azuifer and Azuniverse repository conventions](0001-adopt-azuniverse-conventions.md) | Accepted |
| [ADR-0002: Build Azbus as two crates (`azbus-amqp` and `azbus`) on Azuniverse](0002-two-crate-architecture.md) | Accepted |
| [ADR-0003: Own a sans-I/O pure-Rust AMQP 1.0 codec and transport engine](0003-sans-io-amqp-engine.md) | Accepted |
| [ADR-0004: Build Azbus on Microsoft Oxidizer and `arty` via `azuniverse-runtime`](0004-oxidizer-and-arty-runtime.md) | Accepted |
| [ADR-0005: Dual authentication with SAS tokens, CBS, and Entra ID](0005-dual-auth-cbs-sas-entra.md) | Accepted |
| [ADR-0006: Reserve the 10040 port block and support `UseDevelopmentEmulator=true`](0006-port-block-and-sdk-modes.md) | Accepted |
| [ADR-0007: SQLite WAL broker persistence, deterministic timers, sessions, and transactions](0007-sqlite-broker-persistence.md) | Accepted |
| [ADR-0008: AtomPub Administration REST, SQL-92 filter engine, and operation-level conformance](0008-atompub-filters-and-conformance.md) | Accepted |
| [ADR-0009: Sanitized AMQP 1.0 wire cassettes and offline SDK replay](0009-amqp-wire-cassettes.md) | Accepted |
| [ADR-0010: Check Host and Origin on the HTTP listener](0010-check-host-and-origin-on-the-http-listener.md) | Accepted |
| [ADR-0011: Store large message bodies apart](0011-store-large-message-bodies-apart.md) | Accepted |
