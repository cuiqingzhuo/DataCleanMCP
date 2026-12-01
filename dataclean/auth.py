import hashlib
import hmac
import json
import os
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import httpx
import jwt

from . import db, storage
from .common import Problem, now

DEV = os.getenv("AUTH_MODE", "oidc") == "dev"
ISSUER = os.getenv("OIDC_ISSUER", "")
JWKS_URL = os.getenv("OIDC_JWKS_URL", "")
RESOURCE = f"{storage.PUBLIC_URL}/mcp"
COOKIE = "dataclean_session"
OAUTH_COOKIE = "dataclean_oauth"
REQUEST_LIMIT = int(os.getenv("REQUESTS_PER_MINUTE", "120"))
TENANT_NAME = re.compile(r"[a-zA-Z0-9_-]{1,64}(?:/[a-zA-Z0-9_-]{1,64})?")


@dataclass(frozen=True)
class Principal:
    actor: str
    tenant: str
    can_review: bool
    expires: float


def https_url(value):
    parsed = urlsplit(value)
    return parsed.scheme == "https" and bool(parsed.hostname) and not parsed.username and not parsed.fragment


def settings_check():
    storage.secret()
    if DEV:
        if urlsplit(storage.PUBLIC_URL).hostname not in ("localhost", "127.0.0.1", "::1"):
            raise RuntimeError("Development authentication requires a loopback PUBLIC_URL")
        if not dev_users():
            raise RuntimeError("DEV_USERS is required with development authentication")
    else:
        endpoint_names = ("OIDC_AUTHORIZATION_URL", "OIDC_TOKEN_URL")
        if not all(https_url(url) for url in (storage.PUBLIC_URL, ISSUER, JWKS_URL, *(os.getenv(name, "") for name in endpoint_names))):
            raise RuntimeError("Shared deployments require HTTPS for the public URL and identity-provider endpoints")
        if not all(os.getenv(name) for name in ("AUTH_MEMBERS_FILE", "OIDC_BROWSER_CLIENT_ID", "OIDC_BROWSER_CLIENT_SECRET")):
            raise RuntimeError("Shared deployments require a membership file and browser OAuth client")
        memberships()


@lru_cache(maxsize=1)
def dev_users():
    return json.loads(os.getenv("DEV_USERS", "{}"))


def memberships():
    return json.loads(Path(os.environ["AUTH_MEMBERS_FILE"]).read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def jwks():
    return jwt.PyJWKClient(JWKS_URL, timeout=5)


def resolve(actor, scopes, project, expires):
    allowed = memberships().get(actor, {})
    if not project and len(allowed) == 1:
        project = next(iter(allowed))
    if not isinstance(project, str) or not TENANT_NAME.fullmatch(project):
        raise Problem("PROJECT_FORBIDDEN", "当前身份没有所选项目的权限。", 403)
    role = allowed.get(project)
    if role not in ("member", "reviewer"):
        raise Problem("PROJECT_FORBIDDEN", "当前身份没有所选项目的权限。", 403)
    if "dataclean:use" not in scopes:
        raise Problem("INSUFFICIENT_SCOPE", "访问令牌缺少 dataclean:use 作用域。", 403)
    return Principal(actor, project, role == "reviewer" and "dataclean:review" in scopes, expires)


def unauthorized():
    return Problem("UNAUTHORIZED", "该操作需要有效的访问令牌或网页登录。", 401)


def dev_principal(token, browser=False):
    for value, data in dev_users().items():
        if hmac.compare_digest(value.encode(), token.encode()) and bool(data.get("browser")) == browser:
            tenant = data["project"]
            if TENANT_NAME.fullmatch(tenant) and len(value) >= 24:
                return Principal(data["sub"], tenant, browser and data.get("reviewer", False), now() + 3600)
    raise unauthorized()


def oidc_principal(token, project=None):
    try:
        signing_key = jwks().get_signing_key_from_jwt(token)
        claims = jwt.decode(token, signing_key.key, algorithms=["RS256", "PS256", "ES256"], issuer=ISSUER,
                            audience=RESOURCE, options={"require": ["exp", "iss", "aud", "sub"]})
    except jwt.PyJWTError as exc:
        raise unauthorized() from exc
    scope = claims.get("scope", "")
    if not isinstance(scope, str):
        raise unauthorized()
    return resolve(claims["sub"], scope.split(), project or claims.get("dataclean_project"), claims["exp"])


def bearer(request):
    auth_header = request.headers.get("authorization", "")
    scheme, _, token = auth_header.partition(" ")
    if scheme.lower() != "bearer" or not token or len(token) > 8192:
        raise unauthorized()
    return dev_principal(token) if DEV else oidc_principal(token, request.headers.get("x-dataclean-project"))


def web_principal(request):
    cookie = request.cookies.get(COOKIE)
    if not cookie:
        raise unauthorized()
    try:
        actor, tenant, review = storage.verify("browser", cookie)
    except Problem as exc:
        raise unauthorized() from exc
    if DEV:
        return Principal(actor, tenant, review, now())
    scopes = ["dataclean:use", "dataclean:review"] if review else ["dataclean:use"]
    return resolve(actor, scopes, tenant, now())


def rate(principal):
    minute = int(now() // 60)
    with db.transaction(principal.tenant, write=True) as tx:
        row = tx.one("""
            INSERT INTO rate_buckets (tenant, actor, minute, hits) VALUES (?, ?, ?, 1)
            ON CONFLICT(tenant, actor, minute) DO UPDATE SET hits = rate_buckets.hits + 1
            WHERE rate_buckets.hits < ? RETURNING hits
        """, (principal.tenant, principal.actor, minute, REQUEST_LIMIT))
        if not row:
            raise Problem("RATE_LIMIT", "已达到每分钟请求上限，请稍后重试。", 429, True)


def browser_cookie(response, principal):
    ttl = max(1, min(3600, int(principal.expires - now())))
    cookie = storage.sign("browser", [principal.actor, principal.tenant, principal.can_review], ttl)
    response.set_cookie(COOKIE, cookie, httponly=True, secure=not DEV, samesite="lax", max_age=ttl)


def csrf(request):
    if request.headers.get("origin") != storage.PUBLIC_URL:
        raise Problem("ORIGIN_FORBIDDEN", "请从当前服务的网页提交操作。", 403)


def challenge(verifier):
    import base64
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")


def callback_url():
    return f"{storage.PUBLIC_URL}/auth/callback"


def login_url(state, verifier):
    return os.environ["OIDC_AUTHORIZATION_URL"] + "?" + urlencode({
        "response_type": "code", "client_id": os.environ["OIDC_BROWSER_CLIENT_ID"],
        "redirect_uri": callback_url(), "state": state,
        "scope": "openid dataclean:use dataclean:review", "resource": RESOURCE,
        "code_challenge": challenge(verifier), "code_challenge_method": "S256",
    })


def exchange(code, verifier):
    response = httpx.post(os.environ["OIDC_TOKEN_URL"], timeout=10, data={
        "grant_type": "authorization_code", "code": code, "redirect_uri": callback_url(),
        "resource": RESOURCE, "code_verifier": verifier,
    }, auth=(os.environ["OIDC_BROWSER_CLIENT_ID"], os.environ["OIDC_BROWSER_CLIENT_SECRET"]))
    if response.status_code != 200:
        raise unauthorized()
    access_token = response.json().get("access_token")
    if not isinstance(access_token, str):
        raise unauthorized()
    return oidc_principal(access_token)
