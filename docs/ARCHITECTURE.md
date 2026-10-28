# Architecture

```
TypeScript SDK -> ingest (Go) -> Redpanda -> processor (Go) -> ClickHouse <- query (Go) <- Next.js dashboard
```

**SDK.** Gives every event a stable `event_id`, batches up to 500 events, and retries failed sends with the same ids.

**Ingest.** Checks the API key, validates each event, drops ids it has seen in the last 24 hours (Redis), and writes the rest to Redpanda. It answers `202` with `accepted` and `duplicates` counts.

**Redpanda.** Only a buffer in front of ClickHouse, so ingest stays fast when ClickHouse is slow or down. Events are keyed by user, so one user's events stay in order.

**Processor.** Reads from Redpanda, writes each event to ClickHouse, and commits the offset only after the insert. Malformed messages go to a dead-letter topic.

**ClickHouse.** The analytics store. The events table keeps one row per `event_id`, so a retried or re-delivered event counts once.

**Query and dashboard.** The query service reads ClickHouse directly. The dashboard calls it through a server-side proxy, so the API key never reaches the browser. The funnel counts users who did step A (default `signup`) and then step B (default `payment`) in the last 30 days.

PostgreSQL holds the hashed API key and project row. The three Go services (ingest, processor, query) are one binary, selected by `SERVICE`.

## Metrics

Prometheus scrapes every Go service. The one Grafana board shows:

- accepted events: `analytics_events_total{result="accepted"}`
- dropped duplicates: `analytics_events_total{result="duplicate"}`
- query latency: `analytics_request_duration_seconds{service="query"}` (p95)
