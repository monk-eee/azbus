# ADR-0007: SQLite WAL broker persistence, deterministic timers, sessions, and transactions

- **Status:** Accepted

## Context

Azure Service Bus combines durable message storage with strict transactional invariants: monotonic per-entity sequence numbers, exclusive message locks (`LockToken` + `LockedUntilUtc`), delivery-count escalation to `$deadletterqueue`, scheduled message activation (`ScheduledEnqueueTimeUtc`), message TTL expiration, exclusive session locks (`SessionId`), sliding duplicate-detection windows, and AMQP local transactions (`$coordinator`) spanning multiple entities (send-via).

Microsoft's official Service Bus Emulator delegates persistence to an external SQL Server / Azure SQL Edge container. Azbus requires a single self-contained native binary supporting both disposable `--in-memory` CI runs and durable `--location` disk storage, plus deterministic time advancement via `azuniverse-clock` (`--test-clock`).

## Decision and scope

`azbus::store` implements `BrokerStore` backed by `azuniverse-store` (`=0.2.1` — dedicated SQLite writer thread + concurrent WAL reader pool, exclusive lock file, symlink/schema safety) and `azuniverse-clock`:

- **Single-writer atomicity:** Enqueue (including topic fan-out across subscriptions), PeekLock lease acquisition, settlement (complete/abandon/defer/dead-letter), session lock acquisition, duplicate-detection check-and-insert, and transaction commit execute inside atomic SQLite write transactions on `azuniverse-store`'s writer thread.
- **Deterministic clock-driven transitions:** All timestamps (`enqueued_at_ms`, `locked_until_ms`, `scheduled_enqueue_ms`, `expires_at_ms`, session locks, dedup expiry) are evaluated against the injected `Clock`. Lock expiry, scheduled activation, TTL expiry/dead-lettering, and dedup pruning run lazily on entity access and periodically on a maintenance sweep so advancing `TestClock` produces immediate, deterministic state transitions without wall-clock `sleep()`.
- **Sub-queues in one indexed table:** Main, `$deadletterqueue`, and `$transferdeadletterqueue` share the `messages` table with an explicit `sub_queue` column and covering index `(entity_path, sub_queue, state, sequence_number)`.
- **Transactions:** Staged sends and settlements live in `transactions` scoped to `(conn_id, txn_id)`. `Discharge(fail=false)` applies all staged operations atomically in one SQLite write transaction; `Discharge(fail=true)` or connection drop rolls them back cleanly.

## Alternatives and consequences

- **Pure in-memory `HashMap` broker:** Rejected; breaks durable `--location` mode, restart recovery, and Azuniverse's shared storage/checkpoint model.
- **External Postgres / SQL Server dependency:** Rejected; adds a separate service to start and manage.
- **Consequence:** Write throughput is bounded by SQLite WAL single-writer commit rate, mitigated by WAL batching and `azuniverse-store`'s concurrent reader pool for peek/list/admin queries.

## Verification criteria

- Persistent `--location` restart preserves queues, topics, subscriptions, rules, active/deferred/scheduled/DLQ messages, and monotonic sequence numbers.
- Advancing `TestClock` past `LockDuration` releases locked messages, increments `DeliveryCount`, and moves messages to `$deadletterqueue` once `MaxDeliveryCount` is exceeded — with zero wall-clock sleeps.
- Advancing `TestClock` past `ScheduledEnqueueTimeUtc` makes scheduled messages receivable; advancing past `DuplicateDetectionHistoryTimeWindow` allows the same `MessageId` again.
- Disconnecting an AMQP connection with an uncommitted `$coordinator` transaction leaves zero partial sends or settlements visible.

## Rollout and rollback

The [initial release](../../CHANGELOG.md) included topics, subscriptions, rules, sessions, deduplication and transactions. SQLite schema versions are separate from product versions. Before upgrading an existing data directory, follow the backup and rollback notes for the target release.
