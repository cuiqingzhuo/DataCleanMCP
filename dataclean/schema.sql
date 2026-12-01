CREATE TABLE IF NOT EXISTS uploads (
    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, actor TEXT NOT NULL,
    format TEXT NOT NULL, size BIGINT NOT NULL, checksum TEXT,
    expires DOUBLE PRECISION NOT NULL, state TEXT NOT NULL,
    identity TEXT, job_id TEXT, request_hash TEXT
);
CREATE TABLE IF NOT EXISTS versions (
    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, dataset_id TEXT NOT NULL,
    parent_id TEXT, job_id TEXT NOT NULL UNIQUE, data_key TEXT NOT NULL,
    status TEXT NOT NULL, rows BIGINT NOT NULL, metadata TEXT NOT NULL,
    created DOUBLE PRECISION NOT NULL, export_key TEXT
);
CREATE INDEX IF NOT EXISTS versions_dataset_idx ON versions(tenant, dataset_id);
CREATE TABLE IF NOT EXISTS plans (
    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, dataset_id TEXT NOT NULL,
    version_id TEXT NOT NULL, engine_version TEXT NOT NULL, rules_hash TEXT NOT NULL,
    configuration TEXT NOT NULL, preview TEXT NOT NULL, review_required INTEGER NOT NULL,
    confirmed_by TEXT, confirmed_at DOUBLE PRECISION, job_id TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL,
    idem TEXT NOT NULL, request_hash TEXT NOT NULL, payload TEXT NOT NULL, queue TEXT NOT NULL,
    status TEXT NOT NULL, stage TEXT NOT NULL, created DOUBLE PRECISION NOT NULL,
    updated DOUBLE PRECISION NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
    fence TEXT, lease DOUBLE PRECISION, result_version_id TEXT, result TEXT, error TEXT, trace_id TEXT NOT NULL, trace_parent TEXT,
    UNIQUE(tenant, actor, operation, idem)
);
CREATE INDEX IF NOT EXISTS jobs_tenant_idx ON jobs(tenant, status, queue);
CREATE INDEX IF NOT EXISTS jobs_scheduler_idx ON jobs(status, created);
CREATE TABLE IF NOT EXISTS outbox (
    job_id TEXT PRIMARY KEY, tenant TEXT NOT NULL, queue TEXT NOT NULL, created DOUBLE PRECISION NOT NULL,
    delivered DOUBLE PRECISION
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox(delivered, created);
CREATE TABLE IF NOT EXISTS audit (
    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
    object_id TEXT NOT NULL, created DOUBLE PRECISION NOT NULL, details TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_tenant_idx ON audit(tenant, created);
CREATE TABLE IF NOT EXISTS rate_buckets (
    tenant TEXT NOT NULL, actor TEXT NOT NULL, minute BIGINT NOT NULL, hits INTEGER NOT NULL,
    PRIMARY KEY (tenant, actor, minute)
);
