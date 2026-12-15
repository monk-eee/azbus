# ADR-0006: Reserve the 10040 port block and support `UseDevelopmentEmulator=true`

- **Status:** Accepted

## Context

The Azuniverse port registry assigns default ports in blocks of 10 so products can run side-by-side without collisions (`10000` Azuifer, `10010` Azuniverse host, `10020` Azcipher, `10030` reserved for Event Grid).

Official Azure Service Bus SDKs enforce strict port rules depending on whether `UseDevelopmentEmulator=true` is present in the connection string:

- **With `UseDevelopmentEmulator=true`** (e.g. `Endpoint=sb://127.0.0.1:10040;...;UseDevelopmentEmulator=true;`): SDKs honor the explicit port in `Endpoint` and speak plaintext AMQP on loopback.
- **Without `UseDevelopmentEmulator=true`**: SDKs ignore custom ports in `Endpoint` and connect over TLS on `5671` (AMQPS) or `443` (AMQP-over-WebSockets).

## Decision and scope

Azbus reserves the **`10040` block** in the Azuniverse port registry, with every port independently overridable via CLI flags:

- `10040` (`--amqp-port`): AMQP 1.0 TCP listener (plaintext by default for zero-friction `UseDevelopmentEmulator=true`, upgrading to AMQPS/TLS when `--tls-generate`, `--tls-cert/--tls-key`, or `--tls-pfx` is supplied).
- `10041` (`--http-port`): HTTP/HTTPS listener serving AtomPub Administration REST, HTTP Data Plane REST, and AMQP-over-WebSockets (`/$servicebus/websocket`).
- `10042` (`--admin-port`): Azuniverse shared admin HTTP listener (`/healthz`, `/readyz`, `/status`, `/metrics`, optional `/ui`).

All listeners bind `127.0.0.1` by default. Users targeting non-emulator TLS connection strings without `UseDevelopmentEmulator=true` can pass `--amqp-port 5671 --tls-generate`.

## Alternatives and consequences

- **Default to `5672` / `5300` (Microsoft emulator ports):** Rejected as the default because it breaks Azuniverse's collision-free `100xx` block registry and can collide with local RabbitMQ/ActiveMQ brokers; users who want `5672` can still pass `--amqp-port 5672`.
- **Consequence:** Documentation and `azbus env` emit ready-to-paste `UseDevelopmentEmulator=true` connection strings pointing at `127.0.0.1:10040` (messaging) and `127.0.0.1:10041` (administration).

## Verification criteria

- `azbus serve --in-memory` binds `127.0.0.1:10040`, `127.0.0.1:10041`, and `127.0.0.1:10042` by default and honors `--amqp-port`, `--http-port`, and `--admin-port` overrides (including port `0` for ephemeral test listeners).
- Official Azure Service Bus SDK connects to `Endpoint=sb://127.0.0.1:<port>;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;` without TLS or SDK patches.
- Azuniverse's port registry reserves `10040`–`10042` for Azbus.

## Rollout and rollback

Applied in the initial bootstrap and documented in both `Azbus` and `Azuniverse`.
