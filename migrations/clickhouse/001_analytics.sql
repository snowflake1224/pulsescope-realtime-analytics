CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events_raw
(
    project_id UUID,
    event_id String,
    event_name LowCardinality(String),
    user_id String,
    anonymous_id String,
    event_time DateTime64(3, 'UTC'),
    received_at DateTime64(3, 'UTC'),
    properties String,
    context String,
    schema_version UInt16 DEFAULT 1,
    is_late Bool DEFAULT false,
    replay_id String DEFAULT '',
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
    event_date Date MATERIALIZED toDate(event_time)
)
ENGINE = ReplacingMergeTree(ingested_at)
-- A project/event ID always lands in the same bounded partition, even if a bad retry
-- changes its timestamp or name; ReplacingMergeTree can therefore deduplicate it.
PARTITION BY cityHash64(toString(project_id), event_id) % 16
ORDER BY (project_id, event_id)
TTL event_date + INTERVAL 400 DAY DELETE
SETTINGS index_granularity = 8192;

-- Durable dedup is guaranteed at query time with FINAL; background merges compact copies.
CREATE TABLE IF NOT EXISTS analytics.events_by_minute
(
    project_id UUID,
    minute DateTime,
    event_name LowCardinality(String),
    events AggregateFunction(uniq, String),
    users AggregateFunction(uniq, String)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (project_id, minute, event_name);

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.events_by_minute_mv
TO analytics.events_by_minute AS
SELECT
    project_id,
    toStartOfMinute(event_time) AS minute,
    event_name,
    uniqState(event_id) AS events,
    uniqState(if(user_id != '', user_id, anonymous_id)) AS users
FROM analytics.events_raw
GROUP BY project_id, minute, event_name;

CREATE TABLE IF NOT EXISTS analytics.dead_letters
(
    occurred_at DateTime64(3, 'UTC') DEFAULT now64(3),
    project_id UUID,
    event_id String,
    reason String,
    payload String
)
ENGINE = MergeTree
ORDER BY (project_id, toDate(occurred_at), occurred_at);

CREATE USER IF NOT EXISTS analytics IDENTIFIED WITH plaintext_password BY 'analytics';
GRANT SELECT, INSERT, CREATE TABLE, CREATE VIEW, ALTER, DROP TABLE, DROP VIEW, TRUNCATE ON analytics.* TO analytics;
