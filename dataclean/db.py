import contextlib
import json
import os
import sqlite3
from pathlib import Path

from . import telemetry
from .common import DATA_DIR, Problem, TERMINAL, digest, encode, key, missing, now

DATABASE_URL = os.getenv("DATABASE_URL", "")
SCHEDULER_DATABASE_URL = os.getenv("SCHEDULER_DATABASE_URL", DATABASE_URL)
MAX_QUEUED = int(os.getenv("MAX_QUEUED_PER_TENANT", "20"))
MAX_ACTIVE = int(os.getenv("MAX_ACTIVE_PER_TENANT", "2"))
LEASE = int(os.getenv("JOB_LEASE_SECONDS", "90"))
SCHEMA = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")


class Transaction:
    def __init__(self, connection, pg):
        self.connection = connection
        self.pg = pg

    def run(self, query, args=()):
        return self.connection.execute(query.replace("?", "%s") if self.pg else query, args)

    def one(self, query, args=()):
        return self.run(query, args).fetchone()

    def tenant_lock(self, tenant):
        if self.pg:
            self.run("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", (tenant.split("/", 1)[0],))


@contextlib.contextmanager
def transaction(tenant=None, *, scheduler=False, write=False):
    if DATABASE_URL:
        import psycopg
        from psycopg.rows import dict_row

        dsn = SCHEDULER_DATABASE_URL if scheduler else DATABASE_URL
        with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=5) as connection:
            tx = Transaction(connection, True)
            if tenant:
                tx.run("SELECT set_config('dataclean.tenant', ?, true)", (tenant,))
            yield tx
    else:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(DATA_DIR / "app.sqlite3", timeout=15)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield Transaction(connection, False)
        finally:
            connection.close()


def init():
    if DATABASE_URL:
        with transaction(scheduler=True) as tx:
            tx.one("SELECT 1 FROM jobs LIMIT 1")
        return
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(DATA_DIR / "app.sqlite3", timeout=15)) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        try:
            connection.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
            if "trace_parent" not in {item[1] for item in connection.execute("PRAGMA table_info(jobs)")}:
                connection.execute("ALTER TABLE jobs ADD COLUMN trace_parent TEXT")
            connection.commit()
        except Exception:
            connection.rollback()
            raise


def audit(tx, tenant, actor, action, object_id, details=None):
    tx.run("INSERT INTO audit VALUES (?, ?, ?, ?, ?, ?, ?)",
           (key(), tenant, actor, action, object_id, now(), encode(details or {})))


def object_row(tx, table, object_id, tenant):
    row = tx.one(f"SELECT * FROM {table} WHERE id = ? AND tenant = ?", (object_id, tenant))
    if not row:
        raise missing()
    return row


def version(tx, tenant, args):
    row = object_row(tx, "versions", args["version_id"], tenant)
    if args["dataset_id"] != row["dataset_id"]:
        raise missing()
    return row


def status(row):
    return {"job_id": row["id"], "status": row["status"], "stage": row["stage"],
            "operation": row["operation"], "updated_at": row["updated"], "attempt": row["attempt"],
            "trace_id": row["trace_id"], "result_version_id": row["result_version_id"],
            "result": json.loads(row["result"]) if row["result"] else None,
            "error": json.loads(row["error"]) if row["error"] else None}


def existing(tx, tenant, actor, operation, idem, payload):
    row = tx.one("SELECT * FROM jobs WHERE tenant = ? AND actor = ? AND operation = ? AND idem = ?",
                 (tenant, actor, operation, idem))
    if row and row["request_hash"] != digest(payload):
        raise Problem("IDEMPOTENCY_CONFLICT", "幂等键已用于其他请求。", 409, field="idempotency_key")
    return row


def submit(tx, tenant, actor, operation, payload, idem=None, queue="light", trace_id=None):
    tx.tenant_lock(tenant)
    idem = idem or key()
    row = existing(tx, tenant, actor, operation, idem, payload)
    if row:
        return row
    count = tx.one("SELECT count(*) n FROM jobs WHERE tenant = ? AND status IN ('queued','running','cancel_requested')",
                   (tenant,))["n"]
    if count >= MAX_QUEUED:
        raise Problem("QUEUE_FULL", "项目的队列已满，请稍后重试。", 429, True)
    job_id = key()
    timestamp = now()
    tx.run("""
        INSERT INTO jobs (id, tenant, actor, operation, idem, request_hash, payload, queue, status, stage, created, updated, trace_id, trace_parent)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 'waiting', ?, ?, ?, ?)
    """, (job_id, tenant, actor, operation, idem, digest(payload), encode(payload), queue, timestamp, timestamp,
          trace_id or key().replace("-", ""), telemetry.current_traceparent()))
    tx.run("INSERT INTO outbox (job_id, tenant, queue, created) VALUES (?, ?, ?, ?)",
           (job_id, tenant, queue, timestamp))
    audit(tx, tenant, actor, f"submit.{operation}", job_id, {"queue": queue})
    return object_row(tx, "jobs", job_id, tenant)


def cancel(tenant, job_id, actor):
    with transaction(tenant, write=True) as tx:
        row = object_row(tx, "jobs", job_id, tenant)
        if row["status"] == "queued":
            tx.run("UPDATE jobs SET status = 'cancelled', stage = 'finished', updated = ? WHERE id = ? AND status = 'queued'",
                   (now(), job_id))
        tx.run("UPDATE jobs SET status = 'cancel_requested', updated = ? WHERE id = ? AND status = 'running'",
               (now(), job_id))
        if row["status"] not in TERMINAL and row["status"] != "cancel_requested":
            audit(tx, tenant, actor, "request.cancel", job_id)
        return status(object_row(tx, "jobs", job_id, tenant))


class StaleAttempt(Exception):
    pass


class TenantBusy(Exception):
    pass


def claim(tenant, job_id):
    with transaction(tenant, write=True) as tx:
        tx.tenant_lock(tenant)
        row = object_row(tx, "jobs", job_id, tenant)
        if row["status"] in TERMINAL:
            return None
        timestamp = now()
        if row["status"] == "cancel_requested":
            tx.run("UPDATE jobs SET status = 'cancelled', stage = 'finished', updated = ? WHERE id = ? AND status = 'cancel_requested'",
                   (timestamp, job_id))
            return None
        if row["status"] == "running" and row["lease"] > timestamp:
            raise TenantBusy()
        active = tx.one("""
            SELECT count(*) n FROM jobs WHERE tenant = ? AND id <> ? AND status IN ('running','cancel_requested') AND lease > ?
        """, (tenant, job_id, timestamp))["n"]
        if active >= MAX_ACTIVE:
            raise TenantBusy()
        fence = key()
        changed = tx.run("""
            UPDATE jobs SET status = 'running', stage = 'starting', updated = ?, lease = ?, fence = ?, attempt = attempt + 1
            WHERE id = ? AND status IN ('queued','running')
        """, (timestamp, timestamp + LEASE, fence, job_id)).rowcount
        return object_row(tx, "jobs", job_id, tenant) if changed else None


def heartbeat(tenant, job_id, fence, stage):
    with transaction(tenant, write=True) as tx:
        timestamp = now()
        changed = tx.run("""
            UPDATE jobs SET stage = ?, updated = ?, lease = ? WHERE id = ? AND tenant = ? AND fence = ? AND status = 'running'
        """, (stage, timestamp, timestamp + LEASE, job_id, tenant, fence)).rowcount
        if not changed:
            raise StaleAttempt()


def finish(tenant, job_id, fence, ending, *, publish=None, error=None):
    with transaction(tenant, write=True) as tx:
        row = object_row(tx, "jobs", job_id, tenant)
        if row["fence"] != fence or row["status"] in TERMINAL:
            return False
        timestamp = now()
        if tx.run("""
            UPDATE jobs SET status = 'cancelled', stage = 'finished', updated = ?
            WHERE id = ? AND fence = ? AND status = 'cancel_requested'
        """, (timestamp, job_id, fence)).rowcount:
            ending, publish, error = "cancelled", None, None
        elif not tx.run("""
            UPDATE jobs SET status = ?, stage = 'finished', updated = ?
            WHERE id = ? AND fence = ? AND status = 'running'
        """, (ending, timestamp, job_id, fence)).rowcount:
            # Cancellation may have acquired the row lock after the first UPDATE.
            if not tx.run("""
                UPDATE jobs SET status = 'cancelled', stage = 'finished', updated = ?
                WHERE id = ? AND fence = ? AND status = 'cancel_requested'
            """, (timestamp, job_id, fence)).rowcount:
                return False
            ending, publish, error = "cancelled", None, None
        result, version_id = publish(tx) if publish else (None, None)
        tx.run("UPDATE jobs SET result = ?, result_version_id = ?, error = ? WHERE id = ?",
               (encode(result) if result is not None else None, version_id, encode(error) if error else None, job_id))
        audit(tx, tenant, row["actor"], f"finish.{ending}", job_id, {"operation": row["operation"], "version": version_id})
        return ending in ("succeeded", "rejected")
