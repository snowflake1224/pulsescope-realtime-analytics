# PulseScope — real-time product analytics

![local-first](https://img.shields.io/badge/demo-local--first-0ea5e9)
![terraform](https://img.shields.io/badge/terraform-foundation--only-gray)

A locally runnable event analytics platform: authenticated Go ingestion, Redpanda buffering, Go stream processing, ClickHouse analytics, PostgreSQL control-plane data, Redis hot deduplication, audited replay, dbt marts, a Next.js/Recharts dashboard, TypeScript SDK, load tests, and observability.

> **Local-first demo.** `docker compose up` is the supported path. The Terraform
> under `infra/terraform` is a **foundation-only** sketch (ECR repos, logs,
> encrypted archive bucket) — it is not a turnkey cloud deploy and is not
> required to run the demo.

## Run it

Requirements: Docker Desktop with at least 4 GB available. The compose limits total memory to roughly 3.2 GB and uses ports chosen not to overlap the sibling projects.

```powershell
Copy-Item .env.example .env
docker compose up --build -d --wait
```

Compose automatically runs the one-shot `seed` service after ingest and query
are healthy. It posts deterministic demo data through the public ingest API;
inspect it with `docker compose logs seed`. Re-run it manually after a reset
with `docker compose run --rm seed`. Re-running against existing data is safe:
the demo events have stable IDs and are deduplicated.

Open:

- Dashboard: http://localhost:23003
- Grafana: http://localhost:23004 (`admin` / `admin` for local administration)
- Prometheus: http://localhost:29190
- Ingest API: http://localhost:28082
- Query API: http://localhost:28083
- Replay API: http://localhost:28084

Stop with `docker compose down`; reset all local data with `docker compose down -v`.

## API examples

```powershell
$h = @{ Authorization = "Bearer dev_analytics_key"; "Content-Type" = "application/json" }
$event = '{"event":"signup","user_id":"user-42","anonymous_id":"anon-42","timestamp":"2026-07-10T12:00:00Z","properties":{"plan":"pro"}}'
Invoke-RestMethod -Method Post http://localhost:28082/v1/events -Headers $h -Body $event
Invoke-RestMethod http://localhost:28083/v1/funnels?steps=signup,activation,payment -Headers $h
```

Batch shape is `{"batch":[event, ...]}` with 1–500 events. Every event requires `event` and either `user_id` or `anonymous_id`; clients should supply a stable UUID `event_id`. Unknown top-level fields are rejected, while `properties` and `context` deliberately permit additive evolution.

Replay requires a bounded range (maximum seven days) and a meaningful reason:

```json
{"from":"2026-07-01T00:00:00Z","to":"2026-07-02T00:00:00Z","event":"payment","reason":"Rebuild corrected payment model"}
```

Send it to `POST :28084/v1/replays` with Authorization and optional `X-Actor`. Replayed events retain their IDs, carry `replay_id`, and travel on the isolated `analytics.replay.v1` topic; `ReplacingMergeTree` plus `FINAL` prevents double counting. Every replay state transition is audited in PostgreSQL.

## Development and verification

```powershell
docker run --rm -v "${PWD}:/src" -w /src golang:1.23 go test ./...
docker run --rm -v "${PWD}:/src" -w /src golang:1.23 go vet ./...
docker compose build
docker run --rm -i grafana/k6 run -e INGEST_URL=http://host.docker.internal:28082 -e QUERY_URL=http://host.docker.internal:28083 - < tests/k6/load.js
```

Smoke the running stack (waits for health, posts a `signup` event, queries the funnel):

```powershell
./scripts/smoke.ps1
# or: bash ./scripts/smoke.sh
```

Run the pinned ClickHouse dbt adapter without host Python (uses `dbt/profiles.yml.example`; no host-side `profiles.yml` needed):

```powershell
docker compose --profile tools run --rm dbt
```

## Repository map

- `cmd/analytics`: one hardened Go artifact, selected as ingest/query/processor/replay by `SERVICE`
- `migrations`: idempotent PostgreSQL and ClickHouse initialization
- `web`: server-proxied Next dashboard; API key never reaches the browser
- `sdk/typescript`: batching, retries with jitter, validation, identify, and graceful flush
- `dbt`: deduplicated staging model, product mart, and data tests
- `observability`: Prometheus scraping and provisioned Grafana operations dashboard
- `tests/k6`: simultaneous ingest/query SLO test
- `infra/terraform`: **foundation-only** cloud sketch (registries/logs/archive) — not required for the local demo
- `openapi.yaml`: ingest, query, and replay API contract
- `docs`: HLD/LLD, security model, operations, and cloud deployment guidance

See the [high-level architecture](docs/ARCHITECTURE.md),
[low-level design](docs/LLD.md), [security model](docs/SECURITY.md), and
[operations runbook](docs/RUNBOOK.md).
