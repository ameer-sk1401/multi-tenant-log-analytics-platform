-- PostgreSQL schema: tenants, API keys, alert rules/events.
-- Multi-tenant isolation is enforced with row-level security: the API
-- connects as app_user (non-superuser) and sets app.current_tenant per
-- transaction, so policies below only expose that tenant's rows.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app_user') THEN
    CREATE ROLE app_user LOGIN PASSWORD 'app_password';
  END IF;
END
$$;

CREATE TABLE IF NOT EXISTS tenants (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS api_keys (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  key_hash text NOT NULL UNIQUE,
  prefix text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  revoked_at timestamptz
);

CREATE TABLE IF NOT EXISTS alert_rules (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  name text NOT NULL,
  dsl text NOT NULL DEFAULT '',
  rule_type text NOT NULL DEFAULT 'threshold' CHECK (rule_type IN ('threshold', 'anomaly')),
  threshold_value double precision NOT NULL DEFAULT 100,
  window_minutes int NOT NULL DEFAULT 5,
  min_count int NOT NULL DEFAULT 10,
  channels jsonb NOT NULL DEFAULT '{}'::jsonb,
  enabled boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS alert_events (
  id uuid PRIMARY KEY,
  tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  rule_id uuid NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  fingerprint text NOT NULL UNIQUE,
  status text NOT NULL DEFAULT 'fired',
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_api_keys_hash ON api_keys (key_hash);
CREATE INDEX IF NOT EXISTS idx_alert_rules_tenant ON alert_rules (tenant_id, enabled);
CREATE INDEX IF NOT EXISTS idx_alert_events_tenant_time ON alert_events (tenant_id, created_at DESC);

GRANT SELECT, INSERT, UPDATE, DELETE ON tenants, api_keys, alert_rules, alert_events TO app_user;

ALTER TABLE api_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE alert_rules ENABLE ROW LEVEL SECURITY;
ALTER TABLE alert_events ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON api_keys;
CREATE POLICY tenant_isolation ON api_keys
  USING (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation ON alert_rules;
CREATE POLICY tenant_isolation ON alert_rules
  USING (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid);

DROP POLICY IF EXISTS tenant_isolation ON alert_events;
CREATE POLICY tenant_isolation ON alert_events
  USING (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid)
  WITH CHECK (tenant_id = nullif(current_setting('app.current_tenant', true), '')::uuid);

-- API-key lookup happens before a tenant context exists, so it goes through
-- a SECURITY DEFINER function that returns only the tenant id for a hash.
CREATE OR REPLACE FUNCTION get_tenant_by_api_key_hash(p_hash text)
RETURNS uuid
LANGUAGE sql
SECURITY DEFINER
SET search_path = public
AS $$
  SELECT tenant_id FROM api_keys WHERE key_hash = p_hash AND revoked_at IS NULL;
$$;

-- The alert worker evaluates rules across tenants, then writes each alert
-- back under that tenant's RLS context.
CREATE OR REPLACE FUNCTION list_enabled_alert_rules()
RETURNS SETOF alert_rules
LANGUAGE sql
SECURITY DEFINER
SET search_path = public
AS $$
  SELECT * FROM alert_rules WHERE enabled = true;
$$;

GRANT EXECUTE ON FUNCTION get_tenant_by_api_key_hash(text) TO app_user;
GRANT EXECUTE ON FUNCTION list_enabled_alert_rules() TO app_user;
