# Queue Management Contributor Guidelines

These rules apply to contributors and coding agents working in this extracted capability repository.

## Before changing code

1. Read this file and the root README.
2. Identify the queue-owned invariant and the public contract before adding code or dependencies.
3. Inspect the relevant domain, SPI, application service, PostgreSQL adapter, migrations, and tests.
4. Keep the queue capability reusable: source-owned records (visits, tickets, work orders, shipments)
   remain owned by their originating capabilities.
5. Prefer a coherent, milestone-sized change with explicit acceptance criteria.

## Architecture constraints

- Domain code must remain framework- and persistence-independent.
- Keep dependency direction explicit: adapters depend inward on application/SPI/domain contracts.
- Do not make Queue dependent on a particular host application, POS, CRM, workforce, or logistics
  product.
- Every tenant-scoped read/write must carry authenticated tenant context and an explicit tenant
  predicate; RLS is defense in depth, not authorization.
- Preserve atomicity between queue state, append-only audit, outbox, and idempotency records.
- Preserve outbox lease fencing, expiry checks, bounded retry behavior, and audited dead-letter replay.
- Do not expose payloads or cross-tenant data in operational health snapshots.
- Do not silently change persisted schema or public SPI behavior; add migrations and compatibility
  notes where required.

## Quarkus and build

- Quarkus 4 is managed by the shared Numou Maven parent; do not override individual Quarkus
  extension versions.
- Java 21 is the minimum toolchain for Quarkus 4.
- Keep Quarkus/CDI/JDBC dependencies in adapters or runtime composition, never in the domain.
- Run `mvn --batch-mode --no-transfer-progress verify` with Docker available before claiming
  integration verification.
- Never claim a test, build, workflow, deployment, or migration succeeded without tool evidence.

## Pull requests

Explain the problem, capability boundary, contract/schema effects, test commands and results, and
remaining risks. Keep related changes in one reviewable milestone PR. Do not merge a PR without
explicit authorization.
