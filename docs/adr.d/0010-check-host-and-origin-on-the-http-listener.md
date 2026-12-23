# ADR-0010: Check Host and Origin on the HTTP listener

- **Status:** Accepted

## Context

Azbus runs on developers' machines with authentication off by default. Binding
to loopback keeps other machines out, but not web pages open in the developer's
own browser. Browsers say where a request was sent (`Host`) and which site sent
it (`Origin`), and Azbus ignored both.

## Decision and scope

One check covers the whole HTTP listener: AtomPub, the HTTP data plane, the
WebSocket endpoint and the local token issuer. It runs before authentication,
fault injection and reading the body, and answers `403` naming the setting.

- **Host** must be present once and be one of: an IP address, a single-label
  name, a name ending in `.localhost`, `.internal`, `.local`, `.invalid`,
  `.test` or `.servicebus.windows.net`, or an exact name from `--allow-host` or
  `AZBUS_ALLOW_HOST`. Any port is accepted because containers publish the
  listener on other ports. HTTP/2 `:authority` follows the same rule.
- **Origin** may be absent. When present it must be the same host and port as
  `Host`, or an exact origin from `--allow-origin` or `AZBUS_ALLOW_ORIGIN`.
  The scheme may differ, because a proxy in front of Azbus may terminate TLS.
  `null` is never accepted, since any site can send it.

AMQP on port `10040` is unchanged. The name rules come from `azuniverse-runtime`
(`DataHosts` and `PageOrigin`), so that every product accepts the same names. The
same crate checks the admin listener, with its own list in `--allow-admin-host`.

## Alternatives and consequences

- **Refuse every Origin:** rejected. The Python SDK sends its own address as the
  Origin when it uses WebSockets.
- **Loopback names only:** rejected. Compose services and containers that call
  the host would need a setting for ordinary use.
- **One setting for hosts and origins:** rejected. Trusting a host name shouldn't
  also trust web pages served from it on other ports.
- **Turn authentication on by default:** a larger, breaking change that doesn't
  replace this check. It remains possible later.
- People who reach Azbus by another public-style name must add it once.

## Verification criteria

- Foreign, missing, repeated and malformed `Host`, and foreign, repeated and
  `null` `Origin`, get `403` on every route with no message or queue changed.
- The same requests get `403` rather than `401` when authentication is on.
- IPv4, IPv6, remapped ports, Compose names and added names still work.
- The official SDKs still pass their probes.

## Rollout and rollback

Ships in a patch release with an upgrade note. There is no switch to turn the
check off; roll back by pinning the previous release.
