import argparse
import json
import os
import shutil
import tempfile
import threading
from collections import Counter
from pathlib import Path

from prometheus_client import REGISTRY, start_http_server
from prometheus_client.core import GaugeMetricFamily

from . import db, storage
from .common import DATA_DIR, TEMP_DIR, TERMINAL, encode, file_digest, now


def references(row):
    metadata = json.loads(row["metadata"])
    return {
        object_key: sha256
        for object_key, sha256 in (
            (row["data_key"], metadata["data_sha256"]),
            (row["export_key"], metadata.get("export_sha256")),
            (metadata.get("raw_key"), metadata.get("upload_sha256")),
            (metadata.get("report_key"), metadata.get("report_sha256")),
            (metadata.get("events_key"), metadata.get("report", {}).get("events_sha256")),
        ) if object_key
    }


def list_objects(prefix):
    if storage.BUCKET:
        pager = storage.s3_client().get_paginator("list_objects_v2")
        for page in pager.paginate(Bucket=storage.BUCKET, Prefix=prefix + "/"):
            for obj in page.get("Contents", ()):
                yield obj["Key"], obj["LastModified"].timestamp()
    else:
        root = storage.local_path(prefix)
        for path in root.rglob("*"):
            if path.is_file():
                yield f"{prefix}/{path.relative_to(root).as_posix()}", path.stat().st_mtime


def sweep(apply, age_hours):
    cutoff = now() - age_hours * 3600
    candidates = Counter()
    for prefix in ("incoming", "artifacts"):
        for object_key, mtime in list_objects(prefix):
            if mtime >= cutoff:
                continue
            parts = object_key.split("/")
            with db.transaction(scheduler=True) as tx:
                if prefix == "incoming":
                    item = tx.one("""
                        SELECT u.expires, j.status FROM uploads u LEFT JOIN jobs j ON u.job_id = j.id WHERE u.id = ?
                    """, (parts[1].split(".")[0],))
                    unused = item is None or (item["expires"] < cutoff and (item["status"] is None or item["status"] in TERMINAL))
                else:
                    job = tx.one("SELECT status FROM jobs WHERE id = ?", (parts[1],))
                    unused = job is None or job["status"] in TERMINAL
                    if unused:
                        linked = tx.one("""
                            SELECT 1 FROM versions WHERE data_key = ? OR export_key = ?
                                OR metadata LIKE ? LIMIT 1
                        """, (object_key, object_key, "%" + json.dumps(object_key) + "%"))
                        unused = linked is None
            if unused:
                candidates[prefix] += 1
                if apply:
                    storage.remove_object(object_key)
    if apply:
        with db.transaction(scheduler=True, write=True) as tx:
            tx.run("DELETE FROM rate_buckets WHERE minute < ?", (int(cutoff // 60),))
    for folder in TEMP_DIR.glob("job-*"):
        if not folder.is_dir() or folder.is_symlink() or folder.stat().st_mtime >= cutoff:
            continue
        with db.transaction(scheduler=True) as tx:
            job = tx.one("SELECT status FROM jobs WHERE id = ?", (folder.name[4:40],))
        if job is None or job["status"] in TERMINAL:
            candidates["work"] += 1
            if apply:
                shutil.rmtree(folder)
    print(encode({"applied": apply, "objects": candidates}))


def verify(tenant):
    args = (tenant,) if tenant else ()
    with db.transaction(scheduler=True) as tx:
        rows = tx.run("SELECT * FROM versions" + (" WHERE tenant = ?" if tenant else ""), args).fetchall()
    errors = []
    count = 0
    with tempfile.TemporaryDirectory(dir=DATA_DIR) as path:
        destination = Path(path) / "object"
        for row in rows:
            for object_key, checksum in references(row).items():
                count += 1
                try:
                    storage.read_object(object_key, destination, lambda: None)
                    if checksum is not None and file_digest(destination) != checksum:
                        errors.append({"version_id": row["id"], "detail": "sha256_mismatch", "kind": object_key.rsplit("/", 1)[-1]})
                except Exception as exc:
                    errors.append({"version_id": row["id"], "detail": type(exc).__name__, "kind": object_key.rsplit("/", 1)[-1]})
    print(encode({"versions": len(rows), "checked_objects": count, "errors": errors}))
    return bool(errors)


class QueueMetrics:
    def collect(self):
        status = GaugeMetricFamily("dataclean_jobs", "Retained jobs by queue and status", labels=["queue", "status"])
        wait = GaugeMetricFamily("dataclean_queue_oldest_seconds", "Age of oldest waiting job", labels=["queue"])
        outbox = GaugeMetricFamily("dataclean_outbox_pending", "Pending dispatch events")
        outbox_age = GaugeMetricFamily("dataclean_outbox_oldest_seconds", "Age of oldest pending dispatch event")
        retry = GaugeMetricFamily("dataclean_jobs_retried", "Retained jobs with more than one execution attempt", labels=["queue"])
        free = GaugeMetricFamily("dataclean_work_disk_free_bytes", "Free bytes on the data volume")
        with db.transaction(scheduler=True) as tx:
            for row in tx.run("SELECT queue, status, count(*) n FROM jobs GROUP BY queue, status"):
                status.add_metric([row["queue"], row["status"]], row["n"])
            for row in tx.run("SELECT queue, min(created) oldest FROM jobs WHERE status = 'queued' GROUP BY queue"):
                wait.add_metric([row["queue"]], max(0, now() - row["oldest"]))
            for row in tx.run("SELECT queue, count(*) n FROM jobs WHERE attempt > 1 GROUP BY queue"):
                retry.add_metric([row["queue"]], row["n"])
            backlog = tx.one("SELECT count(*) n, min(created) oldest FROM outbox WHERE delivered IS NULL")
        outbox.add_metric([], backlog["n"])
        outbox_age.add_metric([], max(0, now() - backlog["oldest"]) if backlog["oldest"] else 0)
        free.add_metric([], shutil.disk_usage(DATA_DIR).free)
        yield from (status, wait, outbox, outbox_age, retry, free)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="mode", required=True)
    commands.add_parser("metrics")
    verify_parser = commands.add_parser("verify")
    verify_parser.add_argument("--project")
    sweep_parser = commands.add_parser("sweep")
    sweep_parser.add_argument("--apply", action="store_true")
    sweep_parser.add_argument("--min-age-hours", type=int, default=48, choices=range(24, 721), metavar="24..720")
    args = parser.parse_args()
    db.init()
    if args.mode == "verify":
        return verify(args.project)
    if args.mode == "sweep":
        sweep(args.apply, args.min_age_hours)
        return 0
    REGISTRY.register(QueueMetrics())
    start_http_server(int(os.getenv("METRICS_PORT", "9091")), addr=os.getenv("METRICS_BIND", "127.0.0.1"))
    threading.Event().wait()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
