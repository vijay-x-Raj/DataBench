# 02 — PostgreSQL Database Schema & Multi-Tenant RLS

## 1. Entity-Relationship Overview

The schema enforces a three-level multi-tenant hierarchy (`Organization -> Workspace -> Project`) with Role-Based Access Control (`owner`, `editor`, `viewer`), immutable dataset versioning, content-addressed DAG checkpoints, asynchronous job tracking, and compliance audit logging.

```mermaid
erDiagram
    organizations ||--o{ organization_members : has
    users ||--o{ organization_members : joins
    organizations ||--o{ workspaces : owns
    workspaces ||--o{ projects : contains
    projects ||--o{ project_members : grants
    users ||--o{ project_members : holds
    projects ||--o{ datasets : stores
    datasets ||--o{ dataset_versions : versions
    projects ||--o{ pipelines : defines
    pipelines ||--o{ pipeline_nodes : contains
    pipelines ||--o{ pipeline_edges : connects
    organizations ||--o{ dag_checkpoints : caches
    projects ||--o{ jobs : runs
    organizations ||--o{ audit_logs : records
```

---

## 2. Core DDL (PostgreSQL 16+)

```sql
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------------------------------------------------------------------------
-- Enumerated Types
-- ---------------------------------------------------------------------------
CREATE TYPE org_tier AS ENUM ('free', 'pro', 'team', 'enterprise');
CREATE TYPE rbac_role AS ENUM ('owner', 'editor', 'viewer');
CREATE TYPE ingest_status AS ENUM ('pending_upload', 'ingesting', 'ready', 'failed');
CREATE TYPE job_status AS ENUM ('queued', 'running', 'succeeded', 'failed', 'cancelled');
CREATE TYPE job_type AS ENUM (
    'ingest', 'health_check', 'dag_execute', 'stats_heavy',
    'viz_raster', 'cube_build', 'export_data', 'export_report'
);
CREATE TYPE compute_mode AS ENUM ('sample_50k', 'full_async');

-- ---------------------------------------------------------------------------
-- 1. Organizations & Quotas
-- ---------------------------------------------------------------------------
CREATE TABLE organizations (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slug                TEXT NOT NULL UNIQUE,
    name                TEXT NOT NULL,
    tier                org_tier NOT NULL DEFAULT 'free',
    s3_prefix           TEXT NOT NULL UNIQUE, -- e.g. 'tenants/<uuid>'
    sso_provider        TEXT,                 -- 'oidc' | 'saml' | NULL
    sso_domain          TEXT,
    -- Tier resource quotas enforced by API middleware & worker dispatch
    quota_max_rows      BIGINT NOT NULL DEFAULT 5000000,
    quota_max_storage_gb INT NOT NULL DEFAULT 10,
    quota_max_jobs      INT NOT NULL DEFAULT 2,
    quota_job_timeout_s INT NOT NULL DEFAULT 600,
    quota_cache_ttl_hrs INT NOT NULL DEFAULT 24,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- 2. Users & Memberships
-- ---------------------------------------------------------------------------
CREATE TABLE users (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email               TEXT NOT NULL UNIQUE,
    full_name           TEXT NOT NULL,
    avatar_url          TEXT,
    auth_provider       TEXT NOT NULL DEFAULT 'oauth2', -- 'oauth2' | 'oidc' | 'saml'
    external_subject    TEXT NOT NULL,
    is_active           BOOLEAN NOT NULL DEFAULT true,
    last_login_at       TIMESTAMPTZ,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (auth_provider, external_subject)
);

CREATE TABLE organization_members (
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    user_id             UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role                rbac_role NOT NULL DEFAULT 'viewer',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, user_id)
);

CREATE INDEX idx_org_members_user ON organization_members(user_id);

-- ---------------------------------------------------------------------------
-- 3. Workspaces & Projects
-- ---------------------------------------------------------------------------
CREATE TABLE workspaces (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    description         TEXT,
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (org_id, name)
);

CREATE INDEX idx_workspaces_org ON workspaces(org_id);

CREATE TABLE projects (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    workspace_id        UUID NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    description         TEXT,
    default_compute_mode compute_mode NOT NULL DEFAULT 'sample_50k',
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workspace_id, name)
);

CREATE INDEX idx_projects_org_ws ON projects(org_id, workspace_id);

-- Optional project-level overrides; falls back to organization_members.role if absent
CREATE TABLE project_members (
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    project_id          UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    user_id             UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role                rbac_role NOT NULL,
    PRIMARY KEY (project_id, user_id)
);

-- ---------------------------------------------------------------------------
-- 4. Datasets & Immutable Dataset Versions
-- ---------------------------------------------------------------------------
CREATE TABLE datasets (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    project_id          UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    source_type         TEXT NOT NULL, -- 'csv'|'excel'|'parquet'|'json'|'postgres'|'mysql'|'s3'|'gcs'|'rest'
    connector_config_id UUID,          -- references encrypted secret vault / connector record
    active_version_id   UUID,          -- FK added after dataset_versions creation
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_datasets_org_proj ON datasets(org_id, project_id);

CREATE TABLE dataset_versions (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    dataset_id          UUID NOT NULL REFERENCES datasets(id) ON DELETE CASCADE,
    version_number      INT NOT NULL,
    status              ingest_status NOT NULL DEFAULT 'pending_upload',
    content_sha256      TEXT,          -- immutable hash of full.parquet
    parquet_s3_key      TEXT NOT NULL, -- tenants/{org_id}/datasets/{dataset_id}/v{n}/full.parquet
    sample_s3_key       TEXT,          -- tenants/{org_id}/datasets/{dataset_id}/v{n}/sample_50k.parquet
    cube_s3_key         TEXT,          -- pre-aggregated Mosaic data cube path
    row_count           BIGINT,
    column_count        INT,
    raw_size_bytes      BIGINT,
    parquet_size_bytes  BIGINT,
    -- Column schema: [{ name, logical_type, physical_type, nullable, inferred_format }]
    schema_json         JSONB NOT NULL DEFAULT '[]'::jsonb,
    -- Single-pass streaming sketches (HLL, T-Digest quantiles, Welford moments)
    profile_sketches    JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- YData-style health alerts: [{ code, severity, column, metric, message }]
    health_report       JSONB NOT NULL DEFAULT '{"alerts": []}'::jsonb,
    error_message       TEXT,
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (dataset_id, version_number)
);

ALTER TABLE datasets
    ADD CONSTRAINT fk_datasets_active_version
    FOREIGN KEY (active_version_id) REFERENCES dataset_versions(id) ON DELETE SET NULL;

CREATE INDEX idx_dataset_versions_ds ON dataset_versions(org_id, dataset_id, version_number DESC);
CREATE INDEX idx_dataset_versions_schema_gin ON dataset_versions USING GIN (schema_json);

-- ---------------------------------------------------------------------------
-- 5. Pipelines, Nodes, Edges & SHA-256 Checkpoints
-- ---------------------------------------------------------------------------
CREATE TABLE pipelines (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    project_id          UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name                TEXT NOT NULL,
    description         TEXT,
    revision            INT NOT NULL DEFAULT 1,
    is_valid            BOOLEAN NOT NULL DEFAULT true,
    validation_errors   JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_pipelines_org_proj ON pipelines(org_id, project_id);

CREATE TABLE pipeline_nodes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    pipeline_id         UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    node_key            TEXT NOT NULL, -- stable client/DAG node ID (e.g. 'node_impute_age')
    category            TEXT NOT NULL, -- 'source'|'stateless_transform'|'stateful_fit_transform'|'split'|'resample'|'code_escape'|'sink'
    op_name             TEXT NOT NULL, -- e.g. 'impute_mice', 'split_stratified', 'custom_polars'
    label               TEXT NOT NULL,
    params              JSONB NOT NULL DEFAULT '{}'::jsonb,
    code_spec           JSONB,         -- { language: 'polars'|'sql', source: '...' }
    position_x          DOUBLE PRECISION NOT NULL DEFAULT 0,
    position_y          DOUBLE PRECISION NOT NULL DEFAULT 0,
    is_disabled         BOOLEAN NOT NULL DEFAULT false,
    last_cache_key      TEXT,          -- SHA-256 of canonical node + upstream chain
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (pipeline_id, node_key)
);

CREATE INDEX idx_pipeline_nodes_pipe ON pipeline_nodes(org_id, pipeline_id);

CREATE TABLE pipeline_edges (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    pipeline_id         UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    source_node_key     TEXT NOT NULL,
    source_port         TEXT NOT NULL DEFAULT 'out', -- 'out'|'train'|'val'|'test'
    target_node_key     TEXT NOT NULL,
    target_port         TEXT NOT NULL DEFAULT 'in',  -- 'in'|'fit_ref'|'transform_target'
    UNIQUE (pipeline_id, source_node_key, source_port, target_node_key, target_port)
);

CREATE TABLE dag_checkpoints (
    cache_key           TEXT PRIMARY KEY, -- SHA-256 hex digest
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    compute_mode        compute_mode NOT NULL,
    parquet_s3_key      TEXT NOT NULL,
    fit_state_s3_key    TEXT,          -- serialized Sklearn/scaler/encoder state if stateful
    sketches_s3_key     TEXT,          -- JSON profile sketches for this step
    row_count           BIGINT NOT NULL,
    size_bytes          BIGINT NOT NULL,
    schema_json         JSONB NOT NULL,
    last_accessed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at          TIMESTAMPTZ NOT NULL, -- aligned with S3 lifecycle policy & org tier TTL
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_dag_checkpoints_org_exp ON dag_checkpoints(org_id, expires_at);

-- ---------------------------------------------------------------------------
-- 6. Async Jobs & Enterprise Audit Logs
-- ---------------------------------------------------------------------------
CREATE TABLE jobs (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    project_id          UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    pipeline_id         UUID REFERENCES pipelines(id) ON DELETE SET NULL,
    dataset_version_id  UUID REFERENCES dataset_versions(id) ON DELETE SET NULL,
    type                job_type NOT NULL,
    status              job_status NOT NULL DEFAULT 'queued',
    compute_mode        compute_mode NOT NULL DEFAULT 'full_async',
    idempotency_key     TEXT,
    payload             JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_summary      JSONB,
    progress_pct        SMALLINT NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    current_stage       TEXT,
    error_code          TEXT,
    error_message       TEXT,
    created_by          UUID REFERENCES users(id) ON DELETE SET NULL,
    queued_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ
);

CREATE INDEX idx_jobs_org_status ON jobs(org_id, status, queued_at DESC);
CREATE INDEX idx_jobs_project_recent ON jobs(project_id, queued_at DESC);
CREATE UNIQUE INDEX idx_jobs_idempotency ON jobs(org_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE audit_logs (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id              UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
    actor_user_id       UUID REFERENCES users(id) ON DELETE SET NULL,
    action              TEXT NOT NULL, -- e.g. 'dataset.ingested', 'pipeline.executed', 'export.downloaded'
    resource_type       TEXT NOT NULL,
    resource_id         UUID,
    ip_address          INET,
    metadata            JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_audit_logs_org_time ON audit_logs(org_id, created_at DESC);
```

---

## 3. PostgreSQL Row-Level Security (RLS) Multi-Tenancy

### 3.1 Per-Request Transaction Context

FastAPI's database session dependency opens a transaction and binds verified JWT/RBAC claims into Postgres session-local settings before any ORM or SQL query runs. Using `SET LOCAL` guarantees settings automatically clear when the connection returns to the PgBouncer / asyncpg pool.

```sql
-- Executed at the start of every authenticated request transaction:
SELECT
    set_config('app.current_org_id',  :org_id::text,  true),
    set_config('app.current_user_id', :user_id::text, true),
    set_config('app.current_role',    :role_text,     true); -- 'owner' | 'editor' | 'viewer'
```

### 3.2 RLS Policies

```sql
-- Helper functions to avoid cast errors when GUC is unset
CREATE OR REPLACE FUNCTION app_org_id() RETURNS UUID AS $$
    SELECT NULLIF(current_setting('app.current_org_id', true), '')::UUID;
$$ LANGUAGE SQL STABLE;

CREATE OR REPLACE FUNCTION app_role() RETURNS TEXT AS $$
    SELECT NULLIF(current_setting('app.current_role', true), '');
$$ LANGUAGE SQL STABLE;

-- Enable & FORCE RLS on all tenant-scoped tables (even for table owner in app role)
ALTER TABLE organizations     ENABLE ROW LEVEL SECURITY;
ALTER TABLE organizations     FORCE ROW LEVEL SECURITY;
ALTER TABLE workspaces        ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspaces        FORCE ROW LEVEL SECURITY;
ALTER TABLE projects          ENABLE ROW LEVEL SECURITY;
ALTER TABLE projects          FORCE ROW LEVEL SECURITY;
ALTER TABLE datasets          ENABLE ROW LEVEL SECURITY;
ALTER TABLE datasets          FORCE ROW LEVEL SECURITY;
ALTER TABLE dataset_versions  ENABLE ROW LEVEL SECURITY;
ALTER TABLE dataset_versions  FORCE ROW LEVEL SECURITY;
ALTER TABLE pipelines         ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipelines         FORCE ROW LEVEL SECURITY;
ALTER TABLE pipeline_nodes    ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_nodes    FORCE ROW LEVEL SECURITY;
ALTER TABLE pipeline_edges    ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_edges    FORCE ROW LEVEL SECURITY;
ALTER TABLE dag_checkpoints   ENABLE ROW LEVEL SECURITY;
ALTER TABLE dag_checkpoints   FORCE ROW LEVEL SECURITY;
ALTER TABLE jobs              ENABLE ROW LEVEL SECURITY;
ALTER TABLE jobs              FORCE ROW LEVEL SECURITY;
ALTER TABLE audit_logs        ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_logs        FORCE ROW LEVEL SECURITY;

-- Standard tenant isolation policy template (applied to datasets, dataset_versions,
-- pipelines, pipeline_nodes, pipeline_edges, dag_checkpoints, jobs, projects, workspaces)
CREATE POLICY tenant_read_datasets ON datasets
    FOR SELECT
    USING (org_id = app_org_id());

CREATE POLICY tenant_write_datasets ON datasets
    FOR INSERT
    WITH CHECK (org_id = app_org_id() AND app_role() IN ('owner', 'editor'));

CREATE POLICY tenant_update_datasets ON datasets
    FOR UPDATE
    USING (org_id = app_org_id() AND app_role() IN ('owner', 'editor'))
    WITH CHECK (org_id = app_org_id());

CREATE POLICY tenant_delete_datasets ON datasets
    FOR DELETE
    USING (org_id = app_org_id() AND app_role() = 'owner');

-- Audit logs: append-only for any authenticated tenant role; read restricted to owners
CREATE POLICY tenant_audit_insert ON audit_logs
    FOR INSERT
    WITH CHECK (org_id = app_org_id());

CREATE POLICY tenant_audit_select ON audit_logs
    FOR SELECT
    USING (org_id = app_org_id() AND app_role() = 'owner');
```

> **Worker Service Role:** Background workers authenticate via a dedicated DB role (`workbench_worker`) that still calls `SET LOCAL app.current_org_id = job.org_id` before executing any job query so tenant isolation remains active even inside async worker tasks.
