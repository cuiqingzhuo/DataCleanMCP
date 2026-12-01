import hashlib
import logging
import os
import re
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response
from pydantic import TypeAdapter, ValidationError
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest
from starlette.concurrency import run_in_threadpool

from . import auth, db, service, storage, telemetry
from .common import Problem, encode, key, missing, now
from .contracts import Confirm, TOOLS

WEB = Path(__file__).resolve().parent.parent / "web"
TRACE = re.compile(r"[0-9a-f]{32}")
log = logging.getLogger("dataclean.api")
LATENCY = Histogram("dataclean_http_request_seconds", "HTTP latency in seconds", ["route", "status"])


@asynccontextmanager
async def startup(_):
    auth.settings_check()
    db.init()
    telemetry.configure("dataclean-api")
    yield


app = FastAPI(lifespan=startup, openapi_url=None, docs_url=None, redoc_url=None)


def fail(exc):
    return JSONResponse(exc.payload, status_code=exc.status, headers={"Cache-Control": "no-store"})


@app.exception_handler(Problem)
async def handle_problem(_, exc):
    return fail(exc)


def invalid_request(errors):
    first = errors[0] if errors else {}
    field = ".".join(str(item) for item in first.get("loc", ()) if item not in ("body", "path"))
    return Problem("INVALID_ARGUMENT", "请求参数不符合接口契约。", 422, field=field or None)


@app.exception_handler(RequestValidationError)
async def handle_validation(_, exc):
    return fail(invalid_request(exc.errors()))


@app.middleware("http")
async def observe(request, call_next):
    start = time.monotonic()
    supplied = request.headers.get("x-trace-id", "")
    request.state.trace_id = supplied if TRACE.fullmatch(supplied) else key().replace("-", "")
    with telemetry.span("http.request", request.headers, {"http.request.method": request.method}) as span:
        try:
            response = await call_next(request)
        except Exception as exc:
            log.warning("api.failure %s", encode({"trace_id": request.state.trace_id, "type": type(exc).__name__}))
            response = fail(Problem("UNAVAILABLE", "服务暂时不可用，请稍后重试。", 503, True))
        route = getattr(request.scope.get("route"), "path", "unmatched")
        span.set_attribute("http.route", route)
        span.set_attribute("http.response.status_code", response.status_code)
    LATENCY.labels(route, str(response.status_code)).observe(time.monotonic() - start)
    response.headers["X-Trace-Id"] = request.state.trace_id
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


@app.get("/livez")
def live():
    return {"ok": True}


@app.get("/readyz")
def ready():
    with db.transaction() as tx:
        tx.one("SELECT 1 FROM jobs LIMIT 1")
    if storage.BUCKET:
        storage.s3_client().head_bucket(Bucket=storage.BUCKET)
    else:
        path = storage.local_path("incoming")
        path.mkdir(parents=True, exist_ok=True)
        if not os.access(path, os.W_OK):
            raise Problem("STORAGE_UNAVAILABLE", "对象存储不可写。", 503, True)
    return {"ok": True}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/.well-known/oauth-protected-resource/mcp")
@app.get("/.well-known/oauth-protected-resource")
def metadata():
    return {"resource": auth.RESOURCE, "authorization_servers": [auth.ISSUER] if not auth.DEV else [],
            "scopes_supported": ["dataclean:use"], "bearer_methods_supported": ["header"],
            "resource_name": "DataClean MCP"}


@app.get("/internal/auth")
def mcp_auth(request: Request):
    principal = auth.bearer(request)
    auth.rate(principal)
    return {"actor": principal.actor, "expires_at": principal.expires}


def tool_call(name, request, body, principal):
    contract = TOOLS.get(name)
    if not contract:
        raise missing()
    inputs, outputs, _ = contract
    try:
        args = inputs.model_validate(body).model_dump(mode="json")
    except ValidationError as exc:
        raise invalid_request(exc.errors()) from exc
    result = service.tool(name, args, principal, request.state.trace_id)
    adapter = TypeAdapter(outputs)
    return adapter.dump_python(adapter.validate_python(result), mode="json")


@app.post("/internal/tool/{name}")
def mcp_tool(name: str, request: Request, body: dict):
    return tool_call(name, request, body, auth.bearer(request))


@app.post("/api/actions/{name}")
def web_tool(name: str, request: Request, body: dict):
    if name not in ("begin_upload", "finish_upload", "get_job_status", "cancel_job"):
        raise missing()
    auth.csrf(request)
    principal = auth.web_principal(request)
    auth.rate(principal)
    return tool_call(name, request, body, principal)


def upload_row(tenant, upload_id):
    with db.transaction(tenant) as tx:
        row = db.object_row(tx, "uploads", upload_id, tenant)
        if row["state"] != "pending" or row["expires"] < now():
            raise Problem("UPLOAD_CLOSED", "上传已定稿或已过期。", 409)
        return dict(row)


def commit_upload(tenant, upload_id, stage, destination, sha256):
    with db.transaction(tenant, write=True) as tx:
        tx.tenant_lock(tenant)
        row = db.object_row(tx, "uploads", upload_id, tenant)
        if row["state"] != "pending" or row["expires"] < now():
            raise Problem("UPLOAD_CLOSED", "上传已定稿或已过期。", 409)
        os.replace(stage, destination)
        tx.run("UPDATE uploads SET identity = ? WHERE id = ?", (sha256, upload_id))


@app.put("/api/upload/{upload_id}")
async def upload(upload_id: UUID, token: str, request: Request):
    if storage.BUCKET:
        raise missing()
    tenant, allowed_id = storage.verify("upload", token)
    if str(upload_id) != allowed_id:
        raise missing()
    row = await run_in_threadpool(upload_row, tenant, allowed_id)
    size = row["size"]
    if request.headers.get("content-length") not in (None, str(size)):
        raise Problem("UPLOAD_SIZE", "实际上传大小与声明不一致。", 409, field="size")
    destination = storage.local_path(storage.incoming(allowed_id))
    destination.parent.mkdir(parents=True, exist_ok=True)
    stage = destination.with_name(f"{allowed_id}.{key()}.part")
    checksum = hashlib.sha256()
    count = 0
    try:
        with stage.open("xb") as stream:
            async for block in request.stream():
                count += len(block)
                if count > size:
                    raise Problem("UPLOAD_SIZE", "实际上传大小超过声明限制。", 413, field="size")
                checksum.update(block)
                stream.write(block)
            stream.flush()
            os.fsync(stream.fileno())
        sha256 = checksum.hexdigest()
        if count != size or row["checksum"] and sha256 != row["checksum"]:
            raise Problem("UPLOAD_CHECKSUM", "实际内容与声明的字节数或校验摘要不一致。", 422, field="sha256")
        await run_in_threadpool(commit_upload, tenant, allowed_id, stage, destination, sha256)
    finally:
        stage.unlink(missing_ok=True)
    return Response(status_code=204)


@app.get("/api/files/{token}")
def local_download(token: str):
    if storage.BUCKET:
        raise missing()
    object_key, filename, mime = storage.verify("download", token)
    path = storage.local_path(object_key)
    if not path.is_file():
        raise missing()
    return FileResponse(path, media_type=mime, filename=filename)


@app.get("/api/artifacts/{version_id}/{kind}")
def grant_file(version_id: UUID, kind: str, request: Request):
    principal = auth.web_principal(request)
    auth.rate(principal)
    return service.artifact(principal, str(version_id), kind)


@app.get("/api/plans/{plan_id}")
def get_plan(plan_id: UUID, request: Request):
    principal = auth.web_principal(request)
    auth.rate(principal)
    with db.transaction(principal.tenant) as tx:
        return service.plan_view(db.object_row(tx, "plans", str(plan_id), principal.tenant))


@app.post("/api/plans/{plan_id}/confirm")
def confirm_plan(plan_id: UUID, body: Confirm, request: Request):
    auth.csrf(request)
    principal = auth.web_principal(request)
    auth.rate(principal)
    if not principal.can_review:
        raise Problem("REVIEW_FORBIDDEN", "当前网页身份没有计划确认权限。", 403)
    return service.confirm(principal, str(plan_id), body.rules_digest.lower())


@app.get("/api/session")
def session(request: Request):
    try:
        principal = auth.web_principal(request)
    except Problem as ex:
        if ex.status != 401:
            raise
        return {"authenticated": False, "development": auth.DEV}
    return {"authenticated": True, "development": auth.DEV, "project": principal.tenant,
            "actor": principal.actor, "can_review": principal.can_review}


@app.post("/api/session")
def dev_session(request: Request, body: dict):
    auth.csrf(request)
    if not auth.DEV:
        raise missing()
    token = body.get("token")
    if not isinstance(token, str) or len(token) > 8192:
        raise auth.unauthorized()
    response = JSONResponse({"authenticated": True})
    auth.browser_cookie(response, auth.dev_principal(token, browser=True))
    return response


@app.delete("/api/session")
def logout(request: Request):
    auth.csrf(request)
    response = Response(status_code=204)
    response.delete_cookie(auth.COOKIE)
    return response


@app.get("/auth/login")
def login(next: str = "/"):
    if auth.DEV:
        return RedirectResponse("/")
    path_only = urlsplit(next)
    if path_only.scheme or path_only.netloc or not re.fullmatch(r"/(?:review/[0-9a-f-]{36}|download/[0-9a-f-]{36}/(?:csv|report|reviews))?", path_only.path):
        next = "/"
    state, verifier = secrets.token_urlsafe(32), secrets.token_urlsafe(48)
    response = RedirectResponse(auth.login_url(state, verifier))
    response.set_cookie(auth.OAUTH_COOKIE, storage.sign("oauth", [state, verifier, next], 600),
                        httponly=True, secure=True, samesite="lax", max_age=600, path="/auth/callback")
    return response


@app.get("/auth/callback")
def callback(request: Request, code: str, state: str):
    token = request.cookies.get(auth.OAUTH_COOKIE)
    if not token or auth.DEV:
        raise auth.unauthorized()
    saved_state, verifier, next_path = storage.verify("oauth", token)
    if not secrets.compare_digest(saved_state, state):
        raise auth.unauthorized()
    principal = auth.exchange(code, verifier)
    response = RedirectResponse(next_path, status_code=303)
    response.delete_cookie(auth.OAUTH_COOKIE, path="/auth/callback")
    auth.browser_cookie(response, principal)
    return response


@app.get("/")
@app.get("/review/{object_id}")
@app.get("/download/{object_id}/{kind}")
def workspace():
    return FileResponse(WEB / "index.html", headers={
        "Content-Security-Policy": "default-src 'self'; connect-src 'self' https:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
    })


@app.get("/static/{name}")
def static(name: str):
    if name not in ("app.js", "styles.css"):
        raise missing()
    return FileResponse(WEB / name)
