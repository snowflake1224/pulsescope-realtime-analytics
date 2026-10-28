# Architecture and detailed design

## Goals and guarantees

PulseScope optimizes for low operational cost, predictable local resource use, ordered per-identity processing, and analytically correct results under retries. It accepts single events and batches, exposes near-real-time behavioral queries, supports late arrivals, and reprocesses bounded historical slices without contaminating the source stream.

The delivery contract is at-least-once between ingestion and storage. Correctness comes from two dedup layers: Redis `SET NX` suppresses retries for 24 hours on the hot path; ClickHouse `ReplacingMergeTree` makes `event_id` the durable identity and all correctness-sensitive APIs use `FINAL`. The materialized minute rollup uses `uniqState(event_id)`, so duplicate IDs do not inflate totals.

## High-level flow

1. SDK validates identity, adds UUID/time/schema version, batches, and retries transient responses with exponential jitter.
2. Ingest authenticates in constant time, caps the body and batch, obtains a bounded worker slot, validates, hot-deduplicates, and writes synchronously with all available acknowledgements.
3. The stable Redpanda key is `u:<user_id>` or `a:<anonymous_id>`. Thus one identity stays on one of six partitions and preserves order through processing.
4. Processor validates again. Invalid records enter the isolated DLQ with an error header. Valid records are inserted into ClickHouse and only then is the Kafka offset committed.
5. Identity links are upserted when an event carries both IDs. Events retain original IDs; query-time `coalesce(user_id, anonymous_id)` provides a deterministic canonical identity.
6. Query serves catalog, explorer, active-user, configurable funnel, and cohort endpoints. Dashboard calls these through a server-side proxy.
7. Replay records actor, reason, filter, and state in PostgreSQL, reads a maximum seven-day/100k-event slice from ClickHouse, marks every message with `replay_id`, and publishes to the isolated, one-day-retention replay topic using the original stable partition key.

## Components and failure behavior

**Ingest.** `MAX_INFLIGHT` is a hard admission limit; overflow receives `429 Retry-After: 1`, not an unbounded goroutine. A Redis outage fails closed with 503 because accepting without the advertised hot dedup contract is surprising. A broker failure returns 503. SDK retries preserve IDs.

**Redpanda.** Six event partitions allow horizontal processor scaling by consumer group. Local replication is one; production uses three brokers and replication factor three. Seven-day retention absorbs downstream incidents. The DLQ is a different topic to prevent poison-message loops.

**Processor.** Offset commit follows ClickHouse insert. A crash between those steps repeats an insert, resolved by durable dedup. Invalid JSON/required fields is terminal and commits after DLQ publication. A ClickHouse outage leaves the offset uncommitted and applies a one-second backoff.

**ClickHouse.** Sixteen deterministic event-ID partitions ensure all copies of an ID can be merged even if a malformed retry changes event attributes. Raw data retains 400 days. `is_late` marks event time more than 24 hours before receipt; late records remain queryable and dbt rebuilds produce corrected marts. `properties` and `context` remain JSON strings to permit additive properties without DDL.

**PostgreSQL.** Stores project metadata, identity edges, schema catalog, replay jobs, and append-only audit records. Trigger-based replay auditing ensures callers cannot bypass logs.

**Redis.** Is deliberately ephemeral and memory-capped. Losing it causes additional broker writes, not analytical duplication, after recovery.

## Schema evolution

The immutable envelope has `schema_version`. Additions belong under `properties`/`context` and are immediately accepted. Producers must not change an existing property's type within a version. Breaking changes create a new version in `event_schemas`; processors can branch on the version. Deprecation is metadata-only until all producers and dbt models migrate. Envelope changes follow expand/migrate/contract and old readers must ignore additions only after an explicit deployment (the HTTP decoder intentionally rejects unknown envelope fields).

## Analytics definitions

- Active user: distinct canonical identities with any event, grouped by UTC event date.
- Funnel: identities completing each ordered, caller-configured step within 30 days, computed with ClickHouse `windowFunnel`.
- Cohort: UTC week of an identity's first event, with distinct returners at week offsets 0–8.
- Catalog: event frequency, last occurrence, and observed top-level property keys.
- Explorer: newest 500 raw events, filterable by exact event or user ID.

## Capacity and scaling

Local limits target a 4 GB Docker allocation: one broker core/512 MB, ClickHouse 768 MB, PostgreSQL 256 MB, Redis 160 MB, services/UI/monitoring about 1 GB. Start at 100 events/s; k6 validates ingest p95 below 300 ms and query p95 below 800 ms. Scale partitions before processors, batch ClickHouse inserts for higher throughput, and monitor consumer-group lag. Query replicas are stateless. In production place query behind a cache/load balancer and use ClickHouse replicas.

## Cloud mapping

Build each service into the Terraform-created ECR repositories. Run stateless services on ECS/Fargate or Kubernetes; use managed PostgreSQL and Redis, Redpanda Cloud/MSK, and ClickHouse Cloud. Keep all data services private, expose ingest/query through TLS gateways, source API keys from a secret manager, archive broker segments/DLQ to the encrypted lifecycle-managed bucket, and export Prometheus via OpenTelemetry. Terraform intentionally creates only low-risk shared foundations; managed data/compute choices are organization- and budget-specific and are described rather than silently provisioning expensive resources.
