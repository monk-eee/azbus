# ADR-0008: AtomPub Administration REST, SQL-92 filter engine, and operation-level conformance

- **Status:** Proposed

## Context

Two major gaps in existing local Service Bus emulators are:

1. **No runtime entity management:** Applications and integration tests routinely call `ServiceBusAdministrationClient` (AtomPub XML REST, `api-version=2021-05`) to create/update/delete queues, topics, subscriptions, and rules dynamically at test startup.
2. **Incomplete subscription filtering:** Real Service Bus topics rely on `CorrelationFilter`, `SqlFilter` (SQL-92 subset over `sys.*` and custom user properties with three-valued NULL logic), and `SqlRuleAction` (`SET`/`REMOVE`).

Additionally, every Azuniverse product backs compatibility claims with machine-readable conformance manifests and sanitized recordings rather than ad-hoc checklists.

## Decision and scope

- **AtomPub Administration Plane:** `azbus` serves the Service Bus AtomPub XML REST API on the HTTP port (`10041`) with `azbus::wire` owning the XML DTOs, `api-version` negotiation (`2021-05`, `2017-04`), `$skip`/`$top` feed paging, `$namespaceinfo`, and live `MessageCountDetails`.
- **Bounded SQL-92 Filter & Action Engine (`azbus::filter`):** Implements a hand-written, zero-`unsafe` recursive-descent parser and bounded AST evaluator for Azure Service Bus SQL-92 filters and actions, enforcing hard parse-depth and evaluation-step limits so untrusted expressions cannot stack-overflow or hang the broker.
- **Conformance Manifests:** Canonical JSON manifests under `specs/conformance/` (`amqp-data.json`, `amqp-management.json`, `atompub-admin.json`, `sql-filters.json`, `http-data.json`, `auth.json`) rendered by `azbus conformance export`.

## Alternatives and consequences

- **Static `Config.json` only (like Microsoft's emulator):** Rejected; forces users to rewrite test harnesses that use `ServiceBusAdministrationClient`.
- **Delegate SQL-92 filters to SQLite `WHERE` clauses:** Rejected; SQLite's SQL dialect differs from Azure Service Bus SQL-92 (`sys.*`/`user.*`, `EXISTS()`, `SET`/`REMOVE` actions, case-sensitivity rules) and creates SQL-injection risk.
- **Consequence:** `azbus::filter` must be accompanied by thorough unit tests covering Azure SQL-92 edge cases (NULL comparisons, `LIKE ... ESCAPE`, type coercion, action mutations) and Bolero parser fuzzing.

## Verification criteria

- Official `ServiceBusAdministrationClient` (.NET, Python, JS, Java, Go) creates, reads, lists, updates, and deletes queues, topics, subscriptions, and rules against `http://127.0.0.1:10041`.
- `azbus::filter` passes SQL-92 filter/action conformance tests and rejects excessively nested expressions cleanly without panicking.
- `azbus conformance export` renders current conformance tables directly from `specs/conformance/*.json`.

## Rollout and rollback

`azbus::filter` SQL-92 evaluation lands in `v0.2.0`; AtomPub Administration REST lands in `v0.4.0`; live Azure differential recordings and conformance manifests expand across `v0.1.0`–`v0.5.0`.
