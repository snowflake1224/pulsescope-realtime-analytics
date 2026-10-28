select
  project_id,
  toDate(event_time) as metric_date,
  event_name,
  uniqExact(event_id) as events,
  uniqExact(canonical_identity) as active_users,
  countIf(is_late) as late_events,
  quantileExact(0.95)(dateDiff('millisecond', event_time, received_at)) as p95_arrival_lag_ms
from {{ ref('stg_events') }}
group by project_id, metric_date, event_name
