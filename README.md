# IMBoy Journal

Independent Erlang/OTP application for durable, replicated event journaling used by IMBoy.

## Status

Pre-implementation repository. The production engine decision is RabbitMQ Ra. The initial delivery target is a small, testable Journal MVP with:

- single-node and three-member deployment modes;
- durable append and explicit commit acknowledgement;
- idempotent event acceptance;
- partition-scoped ordering;
- consumer offsets and replay;
- snapshots and restart recovery;
- bounded storage and backpressure.

PostgreSQL projection and full IMBoy WebSocket migration are integration milestones, not implied by this repository bootstrap.

## Design constraints

- Erlang/OTP 28+.
- No Redis and no mandatory RabbitMQ Server.
- MPL-2.0 for this repository; third-party notices and licenses remain intact.
- Never acknowledge an event as durable before the Ra commit/durability contract is satisfied.
- A single-node deployment does not protect against permanent loss of its host or disk.
- A three-member cluster requires independent failure domains for a three-node fault-tolerance claim.

## Development

The repository is being initialized. Build, test, API, operations, and recovery instructions will be added with the implementation.
