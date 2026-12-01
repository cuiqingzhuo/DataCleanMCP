import json
import os
from pathlib import PurePath

from . import db, storage
from .common import ENGINE_VERSION, MAX_CSV, MAX_XLSX, Problem, digest, encode, key, missing, now

HEAVY_BYTES = int(os.getenv("HEAVY_BYTES", str(8 * 1024**2)))


def artifact_page(version_id, kind):
    return f"{storage.PUBLIC_URL}/download/{version_id}/{kind}"


def export_links(row):
    return {"download_url": artifact_page(row["id"], "csv"), "report_url": artifact_page(row["id"], "report"),
            "reviews_url": artifact_page(row["id"], "reviews"), "link_ttl_seconds": storage.DOWNLOAD_TTL}


def output_report(row):
    metadata = json.loads(row["metadata"])
    report = metadata.get("report")
    if not report:
        raise Problem("NO_QUALITY_REPORT", "该版本没有质量验收报告。", 409)
    return {**{name: report[name] for name in ("ruleset_version", "passed", "blocking", "reviews", "rows")},
            "report_url": artifact_page(row["id"], "report"), "reviews_url": artifact_page(row["id"], "reviews")}


def _upload(tx, tenant, actor, args, trace_id):
    if args["size"] > (MAX_CSV if args["format"] == "csv" else MAX_XLSX):
        raise Problem("UPLOAD_SIZE", "文件超过该格式的大小上限。", 413, field="size")
    filename = args["filename"]
    if (not filename.isprintable() or "/" in filename or "\\" in filename
            or PurePath(filename).suffix.lower() != f".{args['format']}"):
        raise Problem("INVALID_FILENAME", "请提供和文件格式一致的文件名。", field="filename")
    tx.tenant_lock(tenant)
    pending = tx.one("SELECT count(*) n FROM uploads WHERE tenant = ? AND state = 'pending' AND expires > ?",
                     (tenant, now()))["n"]
    if pending >= db.MAX_QUEUED:
        raise Problem("UPLOAD_QUOTA", "项目的待上传额度已满，请稍后重试。", 429, True)
    upload_id = key()
    checksum = args["sha256"].lower() if args.get("sha256") else None
    tx.run("""
        INSERT INTO uploads (id, tenant, actor, format, size, checksum, expires, state)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
    """, (upload_id, tenant, actor, args["format"], args["size"], checksum, now() + storage.TTL))
    db.audit(tx, tenant, actor, "begin.upload", upload_id, {"trace_id": trace_id, "size": args["size"]})
    return storage.upload_grant(db.object_row(tx, "uploads", upload_id, tenant))


def _finalize(tx, tenant, actor, args, trace_id):
    tx.tenant_lock(tenant)
    row = db.object_row(tx, "uploads", args["upload_id"], tenant)
    if row["actor"] != actor:
        raise missing()
    if row["job_id"]:
        job = db.object_row(tx, "jobs", row["job_id"], tenant)
        if row["request_hash"] == digest(args):
            return db.status(job)
        if job["error"] and json.loads(job["error"])["code"] == "INVALID_SHEET" and row["expires"] > now():
            # Let the same owner correct sheet selection while the staged upload is still valid.
            pass
        else:
            raise Problem("UPLOAD_ALREADY_FINALIZED", "此上传已用另一组参数定稿。", 409, field="upload_id")
    if row["expires"] < now():
        raise Problem("UPLOAD_EXPIRED", "上传凭证已过期，请重新申请。", 409)
    identity = storage.inspect_upload(row)
    payload = {**args, "format": row["format"], "size": row["size"], "checksum": row["checksum"], "identity": identity}
    job = db.submit(tx, tenant, actor, "ingest", payload, idem=f"{row['id']}:{digest(args)}",
                    queue="heavy" if row["format"] == "xlsx" or row["size"] >= HEAVY_BYTES else "light", trace_id=trace_id)
    tx.run("UPDATE uploads SET state = 'submitted', job_id = ?, request_hash = ? WHERE id = ?",
           (job["id"], digest(args), row["id"]))
    return db.status(job)


def tool(name, args, principal, trace_id):
    tenant, actor = principal.tenant, principal.actor
    if name == "cancel_job":
        return db.cancel(tenant, args["job_id"], actor)
    with db.transaction(tenant, write=name not in ("get_job_status", "validate_data")) as tx:
        if name == "begin_upload":
            return _upload(tx, tenant, actor, args, trace_id)
        if name == "finish_upload":
            return _finalize(tx, tenant, actor, args, trace_id)
        if name == "get_job_status":
            return db.status(db.object_row(tx, "jobs", args["job_id"], tenant))
        if name == "clean_data":
            tx.tenant_lock(tenant)
            plan = db.object_row(tx, "plans", args["plan_id"], tenant)
            payload = {"plan_id": plan["id"], "rules_digest": plan["rules_hash"]}
            previous = db.existing(tx, tenant, actor, "clean", args["idempotency_key"], payload)
            if previous:
                return db.status(previous)
            if plan["engine_version"] != ENGINE_VERSION:
                raise Problem("PLAN_STALE", "规则引擎已更新，请重新预览。", 409, field="plan_id")
            if plan["review_required"] and not plan["confirmed_by"]:
                raise Problem("REVIEW_REQUIRED", f"请在网页确认此计划 {storage.PUBLIC_URL}/review/{plan['id']}", 409, field="plan_id")
            source = db.object_row(tx, "versions", plan["version_id"], tenant)
            queue = "heavy" if source["rows"] >= 50_000 else "light"
            return db.status(db.submit(tx, tenant, actor, "clean", payload, args["idempotency_key"], queue, trace_id))
        row = db.version(tx, tenant, args)
        queue = "heavy" if row["rows"] >= 50_000 else "light"
        if name == "validate_data":
            output = output_report(row)
            if output["ruleset_version"] != args["ruleset_version"]:
                raise Problem("RULESET_MISMATCH", "结果使用了不同的质量规则集版本。", 409, field="ruleset_version")
            return output
        if name == "export_data":
            if row["status"] != "published":
                raise Problem("EXPORT_BLOCKED", "CSV 只开放给已通过验收的清洗版本。", 409, field="version_id")
            tx.tenant_lock(tenant)
            row = db.version(tx, tenant, args)
            if row["export_key"] and storage.exists(row["export_key"]):
                return export_links(row)
            pending = tx.one("""
                SELECT * FROM jobs WHERE tenant = ? AND operation = 'export' AND request_hash = ?
                AND status IN ('queued','running') ORDER BY created LIMIT 1
            """, (tenant, digest(args)))
            return db.status(pending or db.submit(tx, tenant, actor, "export", args, queue=queue, trace_id=trace_id))
        operation = {"profile_data": "profile", "plan_cleaning": "plan"}[name]
        return db.status(db.submit(tx, tenant, actor, operation, args, queue=queue, trace_id=trace_id))


def plan_view(row):
    return {"plan_id": row["id"], "dataset_id": row["dataset_id"], "version_id": row["version_id"],
            "rules_digest": row["rules_hash"], "engine_version": row["engine_version"],
            "configuration": json.loads(row["configuration"]), "preview": json.loads(row["preview"]),
            "review_required": bool(row["review_required"]), "confirmed_by": row["confirmed_by"],
            "confirmed_at": row["confirmed_at"], "review_url": f"{storage.PUBLIC_URL}/review/{row['id']}"}


def confirm(principal, plan_id, rules_digest):
    tenant, actor = principal.tenant, principal.actor
    with db.transaction(tenant, write=True) as tx:
        tx.tenant_lock(tenant)
        plan = db.object_row(tx, "plans", plan_id, tenant)
        if plan["rules_hash"] != rules_digest or plan["engine_version"] != ENGINE_VERSION:
            raise Problem("PLAN_MISMATCH", "计划摘要或规则引擎版本不匹配，请重新查看预览。", 409, field="rules_digest")
        if plan["review_required"] and not plan["confirmed_by"]:
            tx.run("UPDATE plans SET confirmed_by = ?, confirmed_at = ? WHERE id = ?",
                   (actor, now(), plan_id))
            db.audit(tx, tenant, actor, "confirm.plan", plan_id, {"rules_digest": rules_digest})
        return plan_view(db.object_row(tx, "plans", plan_id, tenant))


def artifact(principal, version_id, kind):
    with db.transaction(principal.tenant, write=True) as tx:
        row = db.object_row(tx, "versions", version_id, principal.tenant)
        metadata = json.loads(row["metadata"])
        artifacts = {
            "report": (metadata.get("report_key"), "quality-report.json", "application/json"),
            "reviews": (metadata.get("events_key"), "review-and-lineage.jsonl", "application/x-ndjson"),
            "csv": (row["export_key"] if row["status"] == "published" else None, "cleaned.csv", "text/csv; charset=utf-8"),
        }
        object_key, filename, mime = artifacts.get(kind, (None, None, None))
        if not object_key or not storage.exists(object_key):
            raise missing()
        db.audit(tx, principal.tenant, principal.actor, "grant.artifact", version_id, {"kind": kind})
        return storage.file_grant(object_key, filename, mime)
