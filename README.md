# Numou Queue Management

Reusable, tenant-aware queue lifecycle capability for appointments, service counters, support
visits, operational work queues, and other source-owned work items. Queue owns queue membership,
ordering, assignment/serving lifecycle, audit, idempotency, and its durable outbox; it does not
own the lifecycle of the source record being queued.

## Modules

| Module | Responsibility |
| --- | --- |
| `queue-domain` | Framework-neutral queue and entry model |
| `queue-spi` | Repository, transaction, outbox, and operational-health ports |
| `queue-application` | Tenant-scoped command and dispatch orchestration |
| `queue-postgres-adapter` | PostgreSQL persistence, Flyway migrations, and Quarkus integration tests |

## Build requirements

- Java 21 or newer (Quarkus 4 baseline).
- Maven 3.9+.
- Docker available to run PostgreSQL Testcontainers integration tests.
- Access to the Numou GitHub Maven Packages feed for the shared `numou-parent` and
  `numou-foundation` artifacts.

The repository inherits build conventions and the Quarkus platform BOM from
`tech.kayys.numou:numou-parent:0.1.0-SNAPSHOT`. The shared parent currently pins Quarkus
4.0.1. The root POM intentionally has no filesystem-relative parent path, so this capability
can be cloned and built independently of the Numou monorepo.

Configure Maven credentials for the `github` server id (for example, `GITHUB_ACTOR` and
`GITHUB_TOKEN`) before building:

```bash
mvn --settings .mvn/settings.xml --batch-mode --no-transfer-progress verify
```

The PostgreSQL adapter integration tests start PostgreSQL 16 through Testcontainers and verify
real database behavior. Do not skip these tests when evaluating a release candidate.

## Tenant and reliability boundaries

- Tenant identity must come from an authenticated execution context, never an untrusted request
  field. PostgreSQL RLS supplements explicit tenant predicates.
- Queue state, audit, outbox, and idempotency outcomes are committed atomically.
- Outbox claims use leases and fencing tokens; acknowledgement and retry must be constrained by
  the current, unexpired lease.
- Delivery is at-least-once. Consumers must be idempotent.
- Dead-letter replay is an explicit audited operation, not an automatic reset.

See [PostgreSQL adapter contract](queue-postgres-adapter/README.md) for storage-specific guarantees.

## M6: service counters and agent assignment

The M6 foundation introduces queue-owned operational projections without taking ownership
of workforce records:

- `ServiceCounter` models an open/closed counter scoped to one tenant and queue.
- `ServiceAgent` models queue-facing availability (available, busy, on break, offline)
  and refers to the workforce identity through an opaque external reference.
- `QueueServiceAssignment` records a time-bounded counter/agent assignment with a stable ID.
- `QueueServiceAssignmentService` performs tenant-scoped, idempotent assign/release commands
  through the existing state + audit + outbox transaction boundary.
- Migration V4 adds tenant-scoped tables, foreign keys, RLS policies, history indexes, and
  partial unique indexes that prevent an agent or counter from having more than one active
  assignment.

The PostgreSQL adapter implements `QueueServiceOperationsPort` with tenant-qualified
`SELECT ... FOR UPDATE` reads and transaction-local tenant RLS context. The partial unique
indexes remain the final concurrency guard. Counter/agent writes, assignment history, audit,
outbox, and idempotency must commit atomically through `QueueCommandTransactionPort`.
Quarkus/PostgreSQL integration tests cover assignment persistence, agent availability, release,
and retained assignment history.

Migration V5 adds an optional `service_assignment_id` reference to queue entries. An assigned
counter can claim the next eligible waiting-service entry only while its assignment is active,
its counter is open, and its agent remains busy. The claim and assignment binding are performed
in one PostgreSQL statement using row locks and `SKIP LOCKED`.

The application service exposes assigned claim and assigned transition commands for
`START_SERVING`, `COMPLETE_SERVICE`, `MARK_NO_SHOW`, and `REQUEUE`. Entry transitions are
tenant-scoped and restricted to the assignment that called the entry. Assignment release is
blocked while any entry remains `CALLED` or `SERVING`; completed, no-show, and requeued
entries retain the assignment reference as history. The PostgreSQL integration suite exercises
the assigned claim/serve/complete path and rejects a different assignment's attempt to access
the entry.


## M6-D: counter and agent lifecycle guards

QueueServiceLifecycleService provides tenant-scoped, idempotent, audited lifecycle commands for service counters and agents:

- A counter cannot be closed while it has an active agent assignment. Release the assignment first; assignment release already refuses while a queue entry is CALLED or SERVING.
- An agent cannot start/end a break or go online/offline while an active counter assignment exists. This avoids availability changes that contradict the assignment projection.
- Counter and agent rows are loaded with tenant-qualified FOR UPDATE reads before transition. The state update, audit record, outbox event, and idempotency outcome use the existing command transaction boundary.
- Reopening a counter and returning an agent from break/offline are explicit commands; no silent availability changes are made as a side effect of another operation.

These guards deliberately do not force-release assignments or reassign active work. A future recovery milestone should introduce an explicit, audited handoff/recovery protocol with a fencing token before automated stale-assignment takeover is allowed.
