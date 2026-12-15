# Changelog

All notable changes to Azbus will be documented in this file.

## Unreleased

- Initial two-crate workspace scaffold (`azbus-amqp` and `azbus`) pinning `azuniverse-*` `=0.2.1` and Microsoft Oxidizer/`arty`.
- Product specification (`docs/specs/azbus.md`) and foundational ADRs (`ADR-0001` through `ADR-0008`).
- Sans-I/O pure-Rust AMQP 1.0 codec, SASL (`MSSBCBS`, `PLAIN`, `ANONYMOUS`), `$cbs` `put-token`, and queue send/receive SDK handshake spike on the `10040` port block.
