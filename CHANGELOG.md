# Changelog

All notable changes to Azbus will be documented in this file.

## Unreleased

- Initial two-crate workspace scaffold (`azbus-amqp` and `azbus`) pinning `azuniverse-*` `=0.2.1` and Microsoft Oxidizer/`arty`.
- Product specification (`docs/specs/azbus.md`) and foundational ADRs (`ADR-0001` through `ADR-0008`).
- Sans-I/O pure-Rust AMQP 1.0 codec, SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, and queue send/batch/receive/settle on the `10040` port block.
- `<queue>/$management` AMQP operations: `peek-message`, `renew-lock`, `update-disposition` (including `defer`), `receive-by-sequence-number`, `schedule-message`, and `cancel-scheduled-message`.
- Idempotent `--seed azbus.toml` via `azuniverse-seed` (`=0.2.1`), SQLite schema v2 (`scheduled_enqueue_ms`), `azbus doctor`, and `azbus reset --yes`.
- 5-SDK verification matrix (`.NET`, `Python`, `JavaScript`, `Java`, `Go`) in `.github/workflows/sdk-matrix.yml` and sanitized AMQP 1.0 wire cassettes (`--record-dir`, offline duplex replay in `tests/cassettes/`, ADR-0009).
