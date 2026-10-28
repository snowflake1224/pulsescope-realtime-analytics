CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS projects (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name text NOT NULL UNIQUE,
  api_key_hash text NOT NULL UNIQUE,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS identity_map (
  project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  anonymous_id text NOT NULL,
  user_id text NOT NULL,
  first_seen_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(project_id, anonymous_id)
);
CREATE INDEX IF NOT EXISTS identity_map_user_idx ON identity_map(project_id, user_id);

CREATE TABLE IF NOT EXISTS event_schemas (
  project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  event_name text NOT NULL,
  version integer NOT NULL CHECK (version > 0),
  json_schema jsonb NOT NULL,
  status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','deprecated')),
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(project_id, event_name, version)
);

INSERT INTO projects(name, api_key_hash)
VALUES ('local-demo', encode(digest('dev_analytics_key','sha256'),'hex'))
ON CONFLICT(name) DO NOTHING;
