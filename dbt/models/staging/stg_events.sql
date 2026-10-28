{{ config(materialized='view') }}
select
  project_id,
  event_id,
  concat(toString(project_id), ':', event_id) as project_event_id,
  event_name,
  nullif(user_id, '') as user_id,
  nullif(anonymous_id, '') as anonymous_id,
  coalesce(nullif(user_id, ''), anonymous_id) as canonical_identity,
  event_time,
  received_at,
  properties,
  context,
  schema_version,
  is_late,
  replay_id
from {{ source('analytics', 'events_raw') }}
final
