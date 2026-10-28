# Security model

## Threat model and controls

Internet clients are untrusted. The API requires a bearer project key, compares it in constant time, limits bodies to 2 MiB, caps batches at 500, validates required fields/timestamps/name length, rejects unknown envelope fields, and limits in-flight requests. The dashboard API key remains in the Next server runtime and is never serialized to the browser. Response hardening disables MIME sniffing and framing.

Event properties are untrusted JSON and never interpolated into SQL. All values use driver parameters; the only dynamic query fragment is a generated list of `?` placeholders. HTML renders property JSON as text through React escaping. Query limits are bounded server-side. Replay has hard seven-day and 100k-event bounds, requires a reason, captures `X-Actor`, and has database-triggered audit records.

Container services use private compose networking; only developer endpoints are published. The Go image is distroless and non-root with `no-new-privileges`. Persistent services use pinned images and memory limits. CI scans by building deterministic artifacts; production should add Trivy/Grype and SBOM attestations.

## Production requirements

Local credentials in `.env.example` are intentionally non-secret. Never reuse them. Store API, database, and broker credentials in a managed secret store and rotate project keys. Terminate TLS 1.2+ at an ingress, use mTLS/SASL between services and Redpanda, TLS to ClickHouse/PostgreSQL/Redis, and private subnets/security groups. Replace the single local bearer key with hashed per-project keys loaded from PostgreSQL or an API gateway; scope replay to an operator role and require authenticated actor identity rather than trusting a header.

Create separate least-privilege identities: ingest can write the events topic and Redis dedup keys; processor can read events, write DLQ/ClickHouse/identity edges; query is ClickHouse read-only; replay can read ClickHouse, write events, and update replay/audit metadata. Grafana administration must not be anonymous. Encrypt disks, backups, logs, and archives. Redact or prohibit secrets, payment card data, health data, and raw email addresses in event properties.

## Privacy and retention

Use opaque internal user IDs. The ClickHouse 400-day TTL is a demonstration policy, not legal advice. Implement deletion by identity using controlled ClickHouse mutations and remove PostgreSQL identity edges; record the request without retaining deleted PII. Backup retention must not exceed the approved schedule. Restrict event explorer access because property bags may contain personal data.

## Incident response

Revoke affected keys first, preserve immutable audit/broker evidence, isolate exposed services, identify affected event/project/time ranges, and rotate downstream credentials. Do not run replay until the incident commander approves the exact range and corrected processor version. Document every replay reason and actor. See the runbook for operational commands.
