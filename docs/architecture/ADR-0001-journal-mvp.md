# ADR-0001: Journal MVP architecture

- Status: Accepted for MVP implementation
- License: MPL-2.0
- Runtime: Erlang/OTP 28+
- Production consensus engine: RabbitMQ Ra
- Optional local projector queue: ReplayQ only if measurements justify it
- WARaft: not included
- PostgreSQL: projection/query store; not the authority for accepted journal events

## Goals

1. Provide one Journal API for single-node and multi-node deployments.
2. Acknowledge durable append only after the configured Ra commit and persistence contract is met.
3. Make retries safe through a stable producer idempotency key.
4. Preserve ordering within a journal partition.
5. Expose bounded consumer reads and durable checkpoints.
6. Recover after process/node restart and support snapshots.
7. Bound disk usage and reject new durable writes before exhausting storage.

## Deployment modes

### Embedded

The Journal OTP application runs in each existing Backend BEAM node with its own data directory, Ra identity, supervision tree, and resource budget.

### Dedicated

Three independent Journal BEAM nodes form the Ra cluster. Backend nodes use a narrow authenticated transport adapter. The Journal API and event contract remain identical.

The dedicated transport is a separately gated milestone. Do not expose arbitrary Erlang RPC.

## Durability contract

- A request received by a Backend is not yet durable.
- A proposal accepted by a Ra leader is not yet durable.
- A local WAL append is not sufficient for a three-member cluster acknowledgement.
- Durable success is returned only after Ra reports the command committed under the configured quorum and persistence guarantees.
- A caller timeout is an unknown outcome, not proof of failure. Retrying with the same idempotency key must return the original logical result.
- Single-node mode protects against process/VM restart when storage survives; it does not protect against permanent host/disk loss.
- A three-member cluster requires independent failure domains. A minority partition must not acknowledge new durable writes.

## Event contract

Every durable event has a stable event ID, producer/idempotency key, schema version, event type, partition key, and opaque payload. The Journal does not interpret IMBoy authorization rules or PostgreSQL schemas.

Ordering is guaranteed only within a partition. The partition key for conversation-scoped events is the conversation ID. Cross-partition total ordering is not promised.

Ephemeral events must use a separate API and must never be represented as durably accepted. Protocol control frames such as ping/pong are outside the Journal.

## Consumer contract

Consumers read committed entries in partition order. Checkpoint advancement is monotonic and consumer-scoped. PostgreSQL data changes and the corresponding projector checkpoint must be committed in the same PostgreSQL transaction. Replay is at-least-once; consumers must be idempotent.

Journal log truncation must account for every retention-critical consumer and snapshot. A consumer checkpoint alone is insufficient unless all required consumers have advanced.

## MVP boundaries

MVP 0.1/0.2 does not claim that the whole IMBoy application can operate for 30 minutes without PostgreSQL. That requires Backend event-path migration, authorization leases, projector integration, offline sync, and end-to-end maintenance drills.

Do not migrate all WebSocket business events until the shared contract and failure semantics are tested. Do not add ReplayQ unless direct Ra-log projection is measured to be insufficient.

## Required validation

- OTP 28 compile and tests.
- Single-node durable append and restart recovery.
- Three-member quorum commit and follower restart.
- Leader termination and re-election.
- Minority partition rejects writes.
- Duplicate idempotency key returns the same logical event.
- Same-partition order is stable.
- Caller timeout followed by idempotent query/retry resolves unknown outcome.
- Disk capacity exhaustion produces bounded rejection.
- Snapshot creation, installation, restart, and log compaction preserve recoverability.
- PostgreSQL projector replay is tested separately before claiming database-maintenance autonomy.
