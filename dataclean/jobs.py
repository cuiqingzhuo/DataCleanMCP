import json
import logging
import os
import tempfile
import threading
import time
from pathlib import Path

from . import db, engine, service, storage, telemetry
from .common import ENGINE_VERSION, TEMP_DIR, Problem, digest, encode, file_digest, key, now

log = logging.getLogger("dataclean.jobs")
MAX_ATTEMPTS = int(os.getenv("MAX_JOB_ATTEMPTS", "3"))
MAX_WORK_SECONDS = int(os.getenv("JOB_WORK_SECONDS", "900"))
MAX_WORK_BYTES = int(os.getenv("JOB_WORK_BYTES", str(3 * 1024**3)))
TEMP_DIR.mkdir(parents=True, exist_ok=True)


class RetryWork(Exception):
    pass


class Progress:
    def __init__(self, job, work, interrupted):
        self.job = job
        self.work = work
        self.interrupted = interrupted
        self.stage = "starting"
        self.stop = threading.Event()
        self.failure = None
        self.started = time.monotonic()
        self.last_check = 0
        self.thread = threading.Thread(target=self.watch, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()

    def watch(self):
        while not self.stop.wait(2):
            try:
                self.update()
            except Exception as exc:
                self.failure = exc
                return

    def update(self):
        db.heartbeat(self.job["tenant"], self.job["id"], self.job["fence"], self.stage)

    def __call__(self, stage=None):
        if self.interrupted.is_set():
            raise RetryWork()
        if self.failure:
            raise self.failure
        if stage:
            self.stage = stage
            self.update()
        timestamp = time.monotonic()
        if timestamp - self.started > MAX_WORK_SECONDS:
            raise Problem("WORK_TIMEOUT", "作业超过计算时限。", 422)
        if timestamp - self.last_check >= 1:
            used = sum(path.stat().st_size for path in self.work.rglob("*") if path.is_file())
            if used > MAX_WORK_BYTES:
                raise Problem("WORK_DISK_LIMIT", "作业超过临时盘配额。", 422)
            self.last_check = timestamp


def process(job, work, tick):
    tenant, job_id = job["tenant"], job["id"]
    prefix = f"artifacts/{job_id}/{job['fence']}"

    def put(path, name, mime):
        object_key = f"{prefix}/{name}"
        storage.put_object(path, object_key, mime, tick)
        return object_key

    def insert_version(tx, dataset_id, parent_id, data_key, status, rows, metadata, version_id):
        tx.run("""
            INSERT INTO versions (id, tenant, dataset_id, parent_id, job_id, data_key, status, rows, metadata, created)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (version_id, tenant, dataset_id, parent_id, job_id, data_key, status, rows, encode(metadata), now()))

    return process_operation(job, json.loads(job["payload"]), work, tick, put, insert_version)


def process_operation(job, args, work, tick, put, insert_version):
    tenant, job_id, fence, operation = job["tenant"], job["id"], job["fence"], job["operation"]
    source = work / "input.parquet"
    output = work / "output.parquet"
    published_version = key()
    if operation == "ingest":
        tick("verify_upload")
        raw = work / f"source.{args['format']}"
        storage.read_object(storage.incoming(args["upload_id"]), raw, tick, identity=args["identity"], limit=args["size"])
        checksum = file_digest(raw)
        if raw.stat().st_size != args["size"] or (args["checksum"] and args["checksum"] != checksum):
            raise Problem("UPLOAD_CHECKSUM", "实际内容与声明的字节数或校验摘要不一致。", 422, field="sha256")
        tick("ingest")
        result = engine.ingest(raw, output, args["format"], args, tick)
        tick("stage_artifacts")
        raw_key = put(raw, f"raw.{args['format']}", "application/octet-stream")
        data_key = put(output, "data.parquet", "application/vnd.apache.parquet")
        dataset_id = key()
        result.update(dataset_id=dataset_id, version_id=published_version, sha256=checksum)
        metadata = {"raw_key": raw_key, "upload_sha256": checksum, "data_sha256": file_digest(output),
                    "format": args["format"], "options": {k: args[k] for k in ("sheet", "encoding", "delimiter")},
                    "actor": job["actor"], "engine_version": ENGINE_VERSION}

        def publish(tx):
            insert_version(tx, dataset_id, None, data_key, "raw", result["rows"], metadata, published_version)
            return result, published_version

        return db.finish(tenant, job_id, fence, "succeeded", publish=publish)

    with db.transaction(tenant) as tx:
        plan = db.object_row(tx, "plans", args["plan_id"], tenant) if operation == "clean" else None
        if plan:
            row = db.object_row(tx, "versions", plan["version_id"], tenant)
        else:
            row = db.version(tx, tenant, args)
    tick("fetch_input")
    storage.read_object(row["data_key"], source, tick)
    if file_digest(source) != json.loads(row["metadata"])["data_sha256"]:
        raise Problem("VERSION_CHECKSUM", "输入版本文件的校验摘要不一致。", 409)

    if operation == "profile":
        tick("profile")
        result = engine.profile(source, args["sample_size"], work, tick)
        result.update(dataset_id=row["dataset_id"], version_id=row["id"])
        return db.finish(tenant, job_id, fence, "succeeded", publish=lambda _: (result, None))
    if operation == "export":
        tick("export")
        csv = work / "cleaned.csv"
        engine.export_csv(source, csv, tick)
        tick("stage_artifacts")
        export_key = put(csv, "cleaned.csv", "text/csv; charset=utf-8")
        metadata = {**json.loads(row["metadata"]), "export_sha256": file_digest(csv)}

        def publish(tx):
            tx.run("UPDATE versions SET export_key = ?, metadata = ? WHERE id = ? AND status = 'published'",
                   (export_key, encode(metadata), row["id"]))
            return service.export_links(row), row["id"]

        return db.finish(tenant, job_id, fence, "succeeded", publish=publish)

    config = json.loads(plan["configuration"]) if plan else {name: args[name] for name in ("rules", "quality")}
    rules_digest = digest([row["dataset_id"], row["id"], ENGINE_VERSION, config])
    if plan and (plan["engine_version"] != ENGINE_VERSION or plan["rules_hash"] != rules_digest or args["rules_digest"] != rules_digest):
        raise Problem("PLAN_STALE", "计划已失效，请重新预览。", 409)
    events = work / "review-and-lineage.jsonl"
    tick("preview" if operation == "plan" else "apply_and_validate")
    report = engine.clean(source, output, events, config["rules"], config["quality"], work, tick)
    if operation == "plan":
        plan_id = key()
        required = bool(report["dropped"] or report["reviews"] or any(
            rule["op"] in ("deduplicate", "filter") for rule in config["rules"]))

        def publish(tx):
            tx.run("""
                INSERT INTO plans (id, tenant, dataset_id, version_id, engine_version, rules_hash, configuration,
                                   preview, review_required, job_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (plan_id, tenant, row["dataset_id"], row["id"], ENGINE_VERSION, rules_digest, encode(config),
                  encode(report), int(required), job_id))
            return service.plan_view(db.object_row(tx, "plans", plan_id, tenant)), None

        return db.finish(tenant, job_id, fence, "succeeded", publish=publish)

    if json.loads(plan["preview"])["impact_digest"] != report["impact_digest"]:
        raise Problem("IMPACT_CHANGED", "实际变更与已确认的预览不一致，请重新预览。", 409)
    if plan["review_required"] and not plan["confirmed_by"]:
        raise Problem("REVIEW_REQUIRED", "该计划尚未经过人工确认。", 409)
    report.update(dataset_id=row["dataset_id"], input_version_id=row["id"],
                  result_version_id=published_version, plan_id=plan["id"], rules_digest=rules_digest,
                  processed_at=now(), actor=job["actor"], confirmed_by=plan["confirmed_by"],
                  trace_id=job["trace_id"], data_sha256=file_digest(output), events_sha256=file_digest(events))
    tick("stage_artifacts")
    report_path = work / "quality.json"
    report_path.write_text(encode(report), encoding="utf-8")
    data_key = put(output, "data.parquet", "application/vnd.apache.parquet")
    report_key = put(report_path, "quality.json", "application/json")
    events_key = put(events, "review-and-lineage.jsonl", "application/x-ndjson")
    ending = "succeeded" if report["passed"] else "rejected"
    result = {**report, "report_url": service.artifact_page(published_version, "report"),
              "reviews_url": service.artifact_page(published_version, "reviews")}
    metadata = {"report": report, "report_key": report_key, "events_key": events_key,
                "data_sha256": report["data_sha256"], "report_sha256": file_digest(report_path)}

    def publish(tx):
        insert_version(tx, row["dataset_id"], row["id"], data_key, "published" if report["passed"] else "rejected",
                       report["rows"], metadata, published_version)
        return result, published_version

    return db.finish(tenant, job_id, fence, ending, publish=publish)


def run(tenant, job_id, interrupted=None):
    interrupted = interrupted or threading.Event()
    job = db.claim(tenant, job_id)
    if not job:
        return
    details = {"job_id": job_id, "operation": job["operation"], "attempt": job["attempt"], "trace_id": job["trace_id"]}
    log.info("job.start %s", encode(details))
    try:
        with telemetry.span("worker." + job["operation"], {"traceparent": job["trace_parent"] or ""}, {
            "job.id": job_id, "job.attempt": job["attempt"],
        }):
            with tempfile.TemporaryDirectory(prefix=f"job-{job_id}-", dir=TEMP_DIR) as folder:
                with Progress(job, Path(folder), interrupted) as progress:
                    process(job, Path(folder), progress)
    except db.StaleAttempt:
        db.finish(tenant, job_id, job["fence"], "cancelled")
    except Problem as exc:
        db.finish(tenant, job_id, job["fence"], "failed", error=exc.payload)
        log.info("job.invalid %s", encode({**details, "code": exc.payload["code"]}))
    except Exception as exc:
        log.warning("job.retry %s", encode({**details, "type": type(exc).__name__}))
        if job["attempt"] >= MAX_ATTEMPTS and not interrupted.is_set():
            db.finish(tenant, job_id, job["fence"], "failed", error=Problem(
                "DEPENDENCY_FAILURE", "执行步骤未能完成，请使用任务 ID 查询日志。", 503, True).payload)
        else:
            with db.transaction(tenant, write=True) as tx:
                tx.run("UPDATE jobs SET stage = 'retry_wait', lease = ? WHERE id = ? AND fence = ? AND status = 'running'",
                       (now() + min(60, 2 ** job["attempt"]), job_id, job["fence"]))
            raise RetryWork() from exc
    finally:
        log.info("job.end %s", encode(details))
