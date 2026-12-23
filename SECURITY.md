# Security Policy

## Threat boundary

Azbus is a **local development and testing emulator**. Message payloads, entity
metadata, and test SAS keys are stored unencrypted in SQLite (or memory). Never
run Azbus with production credentials, real customer data, or exposed to untrusted
networks.

By default, Azbus binds strictly to `127.0.0.1` and enforces hard bounds on AMQP
frame sizes, nesting depth, and parser allocations under `#![forbid(unsafe_code)]`.

The HTTP, WebSocket and admin listeners also check the `Host` and `Origin` of every
request, so that other websites open in your browser can't use it
([ADR-0010](docs/adr.d/0010-check-host-and-origin-on-the-http-listener.md)). This
isn't authentication: any program on your machine can still connect unless you
turn on `--auth`.

## Reporting a vulnerability

Please report security issues privately through GitHub Security Advisories on
`monk-eee/azbus` rather than opening a public issue.
