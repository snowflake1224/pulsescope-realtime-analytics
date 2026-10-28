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

CREATE TABLE IF NOT EXISTS replay_jobs (
  id uuid PRIMARY KEY,
  project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  status text NOT NULL CHECK (status IN ('running','completed','failed')),
  requested_by text NOT NULL,
  reason text NOT NULL,
  from_time timestamptz NOT NULL,
  to_time timestamptz NOT NULL,
  event_name text NOT NULL DEFAULT '',
  event_count bigint NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz
);

CREATE TABLE IF NOT EXISTS audit_log (
  id bigserial PRIMARY KEY,
  actor text NOT NULL,
  action text NOT NULL,
  resource_type text NOT NULL,
  resource_id text NOT NULL,
  detail jsonb NOT NULL DEFAULT '{}',
  occurred_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE FUNCTION audit_replay() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO audit_log(actor,action,resource_type,resource_id,detail)
  VALUES(NEW.requested_by, TG_OP, 'replay', NEW.id::text,
    jsonb_build_object('status',NEW.status,'reason',NEW.reason,'event_count',NEW.event_count));
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS replay_audit ON replay_jobs;
CREATE TRIGGER replay_audit AFTER INSERT OR UPDATE ON replay_jobs
FOR EACH ROW EXECUTE FUNCTION audit_replay();

INSERT INTO projects(name, api_key_hash)
VALUES ('local-demo', encode(digest('dev_analytics_key','sha256'),'hex'))
ON CONFLICT(name) DO NOTHING;
