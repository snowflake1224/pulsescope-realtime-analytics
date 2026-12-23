# PulseScope

A small product-analytics system. A TypeScript SDK batches events, each with a stable `event_id`. A Go ingest service accepts them and puts them on Redpanda, a Go processor writes them to ClickHouse, and a Next.js dashboard shows a funnel: users who did step A and then step B.

If a client retries an event with the same `event_id`, it is counted once. Two layers handle this:

- Ingest drops ids it has seen in the last 24 hours with a Redis `SETNX`. It removes those keys again if the write to Redpanda fails, so the client's retry is not dropped.
- The ClickHouse table (`ReplacingMergeTree`, ordered by `event_id`) keeps one row per `event_id`, and queries read it with `FINAL`. This also covers retries after 24 hours and replays, which keep the same `event_id`.

Stack: Go, Redpanda (Kafka API), ClickHouse, PostgreSQL (projects and API keys), Redis (ingest dedup), Next.js, Prometheus and Grafana.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the one-page design.

## Run it

Requirements: Docker Desktop with about 4 GB of memory available.

```powershell
Copy-Item .env.example .env
docker compose up --build -d --wait
```

A one-shot `seed` service posts demo data through the ingest API once the stack is healthy (`docker compose logs seed`). Re-running it with `docker compose run --rm seed` is safe because the demo events have stable ids.

Local URLs:

- Dashboard: http://localhost:23003
- Grafana: http://localhost:23004 (`admin` / `admin`)
- Prometheus: http://localhost:29190
- Ingest API: http://localhost:28082
- Query API: http://localhost:28083

Stop with `docker compose down`. Reset all data with `docker compose down -v`.

## API example

```powershell
$h = @{ Authorization = "Bearer dev_analytics_key"; "Content-Type" = "application/json" }
$event = '{"event_id":"550e8400-e29b-41d4-a716-446655440000","event":"signup","user_id":"user-42","properties":{"plan":"pro"}}'
Invoke-RestMethod -Method Post http://localhost:28082/v1/events -Headers $h -Body $event
Invoke-RestMethod -Method Post http://localhost:28082/v1/events -Headers $h -Body $event   # duplicates: 1
Invoke-RestMethod "http://localhost:28083/v1/funnels?steps=signup,payment" -Headers $h
```

Batches go to `/v1/batch` as `{"batch":[event, ...]}` with 1–500 events. Every event needs `event` and either `user_id` or `anonymous_id`. The full contract is in [openapi.yaml](openapi.yaml).

## Checks

```powershell
docker run --rm -v "${PWD}:/src" -w /src golang:1.23 go test ./...
./scripts/smoke.ps1        # or: bash ./scripts/smoke.sh
docker run --rm -i grafana/k6 run -e INGEST_URL=http://host.docker.internal:28082 -e QUERY_URL=http://host.docker.internal:28083 - < tests/k6/load.js
```

The smoke script posts a `signup` event and checks that the funnel endpoint answers.

`tests/k6/load.js` is a laptop check. It sends about 100 events/s for 30 seconds while querying, and the run fails if ingest p95 goes over 300 ms or query p95 goes over 800 ms. Those are pass conditions for the test, not a production measurement.

## Deploy

Docker Compose is the deploy. On a real cloud account this would be one VM running the same containers, with secrets in an env file instead of the defaults in `.env.example`.

## Layout

- `sdk/typescript`: batching client with stable event ids and retries
- `cmd/analytics`: one Go binary; `SERVICE` picks `ingest`, `processor`, or `query`
- `migrations`: ClickHouse events table and the PostgreSQL project / API-key tables
- `web`: Next.js dashboard
- `observability`: Prometheus scrape config and one Grafana board
- `tests/k6/load.js`: the load check
