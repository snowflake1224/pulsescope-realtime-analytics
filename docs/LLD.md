# Low-level design

## Event contract

The immutable envelope is `event_id`, `event`, `user_id`/`anonymous_id`,
`timestamp`, `received_at`, `schema_version`, `properties`, and `context`.
`event_id` is the idempotency key. Producers may add keys below `properties`
and `context` without an envelope deployment. A breaking property change uses a
new positive `schema_version` and is registered in PostgreSQL `event_schemas`.

Single ingest accepts one envelope at `POST /v1/events`; batch ingest accepts
`{"batch":[]}` at `POST /v1/batch`. The service requires a bearer key, limits
the body to 2 MiB, limits a batch to 500, and rejects a missing identity, empty
or overlong event name, and timestamps over five minutes in the future.
Responses distinguish validation (`400`/`422`), admission pressure (`429`),
and unavailable dependencies (`503`).

## Ingestion and ordering

Admission uses a fixed-size semaphore. It does not create a goroutine or buffer
for excess requests, so memory is bounded under overload. After validation,
Redis `SET NX EX 86400` reserves each event ID. The reservation is removed if
the Redpanda write fails, allowing a safe client retry.

The Redpanda key is `u:<user_id>` when known and otherwise
`a:<anonymous_id>`. It is stable across retries and preserves identity-local
ordering within a partition. Writers require all available acknowledgements.
The SDK assigns UUIDs before its first attempt and retains failed batches, so
all retries carry the same IDs.

## Processor state machine

The processor manually commits offsets:

1. Fetch one message and update the lag gauge.
2. Decode and validate the required immutable fields.
3. For terminal invalid data, publish the original bytes to
   `analytics.dlq.v1`, append a diagnostic ClickHouse row, then commit.
4. Resolve a known anonymous identity from PostgreSQL.
5. Insert the event into ClickHouse and upsert a new identity edge when both
   IDs are present.
6. Commit only after the durable insert succeeds.

A crash between steps 5 and 6 repeats the insert. `events_raw` uses
`ReplacingMergeTree` with deterministic event-ID partitioning and `ORDER BY
event_id`; correctness-sensitive queries use `FINAL`. Events arriving more
than 24 hours after event time are marked `is_late` but are not discarded.

## Storage layout

`events_raw` retains the original event and ingestion timestamps, identities,
JSON property bags, schema version, late flag, and replay provenance. Sixteen
hash partitions guarantee duplicate IDs can merge even if another envelope
field changes. The 400-day TTL is a configurable demonstration default.

`events_by_minute_mv` writes `uniqState(event_id)` and
`uniqState(canonical identity)` into an `AggregatingMergeTree`, making the
rollup retry-safe. `dead_letters` supports bounded operational inspection.

PostgreSQL owns projects and key hashes, identity edges, schema registrations,
replay job state, and replay audit records. The replay trigger captures every
insert and state transition independently of application logging. Redis is
ephemeral and memory-capped; durable correctness does not depend on its
survival.

## Query contracts

- `/v1/catalog` returns distinct event counts, last-seen time, and observed
  top-level property names.
- `/v1/explorer` accepts exact `event`, exact `user_id`, and a server-bounded
  `limit` of at most 500.
- `/v1/active-users` returns distinct canonical identities by UTC date for the
  latest 30 days.
- `/v1/funnels?steps=a,b,c` accepts two to eight ordered event names and uses a
  30-day `windowFunnel`.
- `/v1/retention` groups users by first-event UTC week and emits week offsets
  zero through eight.

Every query uses bound values. Funnel SQL generates only a bounded list of
constant placeholder expressions; caller text is never interpolated.

## Replay

Replay accepts a half-open UTC range `[from,to)`, optional exact event name,
operator actor, and mandatory reason. A job is limited to seven days and
100,000 source rows. It reads deduplicated source events with `FINAL`, adds a
new `replay_id`, and publishes to the isolated one-day-retention replay topic.
The processor consumes that topic through the same durable path. Original
event IDs are retained, so replay cannot inflate correctness-sensitive
metrics. PostgreSQL records running/completed/failed state and event count,
while the database trigger creates the audit trail.

## dbt and dashboard

`stg_events` exposes the deduplicated stream and canonical identity.
`product_metrics` materializes event volume, active users, late-event volume,
and p95 arrival lag by day and event. Tests enforce unique/non-null IDs and
required dimensions. The Next server proxies queries with the key in its
server environment; browsers never receive the key. Recharts renders active
users and funnel conversion, while explorer and retention use bounded API
results.

## Shutdown and recovery

HTTP services stop accepting traffic, allow up to ten seconds for in-flight
requests, and then close clients. The processor exits on cancellation without
committing an unfinished message. Redpanda retention is the short-term
recovery buffer; PostgreSQL and ClickHouse use named volumes locally and
managed backups in production. See `RUNBOOK.md` for operator procedures and
`SECURITY.md` for trust boundaries and production hardening.
