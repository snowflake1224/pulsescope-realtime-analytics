# Operations runbook

## Normal checks

`docker compose ps` should show every long-running service healthy/running and `topic-init` exited zero. Check `/health/ready` on host ports 28082–28084. Grafana tracks ingest rate, p95 query latency, broker availability, duplicates, DLQ rate, and consumer lag. A healthy pipeline has sustained lag near zero and no DLQ growth.

Back up control metadata with `docker compose exec postgres pg_dump -U analytics analytics > control.sql`. Local ClickHouse data is reproducible from the retained broker only during its seven-day retention; production requires replicated ClickHouse backups and object-storage archives.

## Consumer lag

1. Confirm Redpanda and ClickHouse health and free disk.
2. Inspect `docker compose logs --since 10m processor clickhouse redpanda`.
3. If inserts are healthy but throughput is low, add processor replicas: `docker compose up -d --scale processor=2`. Never exceed six (partition count).
4. If ClickHouse is overloaded, reduce producers or return 429 at ingress; do not increase processor concurrency blindly.
5. After recovery, verify lag drains and active-user totals advance.

## DLQ growth

Inspect safely with `docker compose exec redpanda rpk topic consume analytics.dlq.v1 -n 10`. Error headers distinguish malformed payloads. Fix the producer or versioned processor, deploy, then use a separately reviewed republisher. Never pipe the entire DLQ back automatically; poison events will loop. Preserve original IDs.

## Ingest 429/503

429 means bounded admission is working. SDKs back off; assess RPS and raise `MAX_INFLIGHT` only after CPU/broker capacity. A 503 with `dedup unavailable` points to Redis; `broker unavailable` points to Redpanda. Restore dependency health before retrying. Duplicate IDs are safe.

## Slow queries

Check query p95, ClickHouse memory/disk, and concurrent explorer calls. Keep explorer at 500 rows. Confirm APIs use `FINAL`; removing it trades correctness for speed. For sustained production volume, create projections/pre-aggregations and use replicas rather than increasing local memory. dbt marts should handle long-range reporting.

## Replay procedure

1. Record incident/change ticket, actor, exact UTC range, event filter, expected count, and corrected processor version.
2. Dry-run the equivalent ClickHouse count and ensure it is below 100k.
3. POST the job once. Observe processor lag and ClickHouse insertion errors.
4. Verify `replay_jobs.status`, `event_count`, and matching `audit_log` rows in PostgreSQL.
5. Verify explorer records carry the replay ID and analytical distinct counts do not inflate.
6. If replay fails midstream, durable IDs make a rerun safe; use a new reason/job ID and preserve the failed audit trail.

## Recovery and reset

Restart an individual stateless service with `docker compose restart ingest|query|processor|replay`. Rebuilding does not erase volumes. For an intentional local reset use `docker compose down -v` then `docker compose up --build -d --wait` and rerun `scripts/seed_demo.py`. Never use the reset procedure in production.

## Deployment

Apply database expansions first, then processor, ingest/SDK, query, and web. Contract old schema only after traffic confirms migration. Use rolling replacement for stateless services and one consumer canary before scaling. Roll back binaries freely when schema is additive; never roll back a destructive migration. Terraform: run `fmt`, `validate`, `plan`, obtain approval, then `apply`; its ECR/S3 resources may incur cloud charges and are not needed locally.
