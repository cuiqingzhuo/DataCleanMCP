import base64
import contextlib
import hashlib
import hmac
import json
import os
from urllib.parse import quote

from .common import DATA_DIR, Problem, encode, file_digest, key, now

PUBLIC_URL = os.getenv("PUBLIC_URL", "http://127.0.0.1:8080").rstrip("/")
BUCKET = os.getenv("S3_BUCKET", "")
TTL = int(os.getenv("UPLOAD_TTL_SECONDS", "900"))
DOWNLOAD_TTL = int(os.getenv("DOWNLOAD_TTL_SECONDS", "120"))


def secret():
    secret_value = os.getenv("SIGNING_SECRET", "")
    if len(secret_value) < 32:
        raise RuntimeError("SIGNING_SECRET must contain at least 32 characters")
    return secret_value.encode()


def sign(purpose, data, ttl):
    body = base64.urlsafe_b64encode(encode([purpose, data, now() + ttl]).encode()).decode().rstrip("=")
    mac = hmac.new(secret(), body.encode(), hashlib.sha256).hexdigest()
    return f"{body}.{mac}"


def verify(purpose, token):
    try:
        body, mac = token.split(".", 1)
        expected = hmac.new(secret(), body.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, mac):
            raise ValueError
        actual, data, expiry = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        if purpose != actual or expiry < now():
            raise ValueError
        return data
    except (ValueError, TypeError, UnicodeError) as exc:
        raise Problem("INVALID_LINK", "链接无效或已过期，请重新申请。", 403) from exc


def s3_client(public=False):
    import boto3
    from botocore.config import Config

    endpoint = (os.getenv("S3_PUBLIC_ENDPOINT") if public else None) or os.getenv("S3_ENDPOINT")
    return boto3.client("s3", endpoint_url=endpoint, region_name=os.getenv("AWS_REGION", "us-east-1"),
                        config=Config(signature_version="s3v4", connect_timeout=5, read_timeout=30,
                                      s3={"addressing_style": os.getenv("S3_ADDRESSING_STYLE", "auto")}))


def incoming(upload_id):
    return f"incoming/{upload_id}"


def local_path(object_key):
    root = (DATA_DIR / "objects").resolve()
    path = (root / object_key).resolve()
    if not path.is_relative_to(root) or path == root:
        raise ValueError("Invalid object key")
    return path


def upload_grant(row):
    ttl = min(TTL, max(1, int(row["expires"] - now())))
    if BUCKET:
        params = {"Bucket": BUCKET, "Key": incoming(row["id"]), "ContentLength": row["size"]}
        headers = {}
        if row["checksum"]:
            checksum = base64.b64encode(bytes.fromhex(row["checksum"])).decode()
            params["ChecksumSHA256"] = checksum
            headers["x-amz-checksum-sha256"] = checksum
        url = s3_client(public=True).generate_presigned_url("put_object", Params=params, ExpiresIn=ttl)
    else:
        token = sign("upload", [row["tenant"], row["id"]], ttl)
        url = f"{PUBLIC_URL}/api/upload/{row['id']}?token={quote(token)}"
        headers = {}
    return {"upload_id": row["id"], "upload_url": url, "upload_headers": headers,
            "allowed_size": row["size"], "expires_at": row["expires"]}


def inspect_upload(row):
    if BUCKET:
        from botocore.exceptions import ClientError

        try:
            info = s3_client().head_object(Bucket=BUCKET, Key=incoming(row["id"]))
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                raise Problem("UPLOAD_MISSING", "上传对象尚未收到。", 409, True) from exc
            raise
        if info["ContentLength"] != row["size"]:
            raise Problem("UPLOAD_SIZE", "实际上传大小与声明不一致。", 409, field="size")
        return {"etag": info["ETag"], "s3_version": info.get("VersionId")}
    path = local_path(incoming(row["id"]))
    if not path.is_file() or not row["identity"]:
        raise Problem("UPLOAD_MISSING", "上传对象尚未收到。", 409, True)
    if path.stat().st_size != row["size"]:
        raise Problem("UPLOAD_SIZE", "实际上传大小与声明不一致。", 409, field="size")
    return {"sha256": row["identity"]}


def read_object(object_key, destination, tick, *, identity=None, limit=None):
    with contextlib.ExitStack() as stack:
        target = stack.enter_context(destination.open("wb"))
        if BUCKET:
            from botocore.exceptions import ClientError

            options = {"Bucket": BUCKET, "Key": object_key}
            if identity:
                options["IfMatch"] = identity["etag"]
                if identity.get("s3_version"):
                    options["VersionId"] = identity["s3_version"]
            try:
                data = s3_client().get_object(**options)["Body"]
            except ClientError as exc:
                if identity and exc.response["ResponseMetadata"]["HTTPStatusCode"] in (404, 412):
                    raise Problem("UPLOAD_CHANGED", "上传对象已变化或过期，请重新上传。", 409) from exc
                raise
            source = stack.enter_context(contextlib.closing(data))
        else:
            source = stack.enter_context(local_path(object_key).open("rb"))
        total = 0
        while block := source.read(1024**2):
            total += len(block)
            if limit is not None and total > limit:
                raise Problem("UPLOAD_SIZE", "实际上传大小超过声明限制。", field="size")
            target.write(block)
            tick()
    if identity and identity.get("sha256") and identity["sha256"] != file_digest(destination):
        raise Problem("UPLOAD_CHANGED", "上传对象已变化，请重新上传。", 409)


def put_object(path, object_key, content_type, tick):
    if BUCKET:
        from boto3.s3.transfer import TransferConfig

        s3_client().upload_file(str(path), BUCKET, object_key, ExtraArgs={"ContentType": content_type},
                                Callback=lambda _: tick(), Config=TransferConfig(use_threads=False))
    else:
        destination = local_path(object_key)
        destination.parent.mkdir(parents=True, exist_ok=True)
        stage = destination.with_name(f"{destination.name}.{key()}.part")
        try:
            with path.open("rb") as source, stage.open("wb") as target:
                while block := source.read(1024**2):
                    target.write(block)
                    tick()
                target.flush()
                os.fsync(target.fileno())
            os.replace(stage, destination)
        finally:
            stage.unlink(missing_ok=True)


def exists(object_key):
    if BUCKET:
        from botocore.exceptions import ClientError
        try:
            s3_client().head_object(Bucket=BUCKET, Key=object_key)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                return False
            raise
        return True
    return local_path(object_key).is_file()


def remove_object(object_key):
    if BUCKET:
        s3_client().delete_object(Bucket=BUCKET, Key=object_key)
    else:
        local_path(object_key).unlink(missing_ok=True)


def file_grant(object_key, filename, content_type):
    if BUCKET:
        url = s3_client(public=True).generate_presigned_url("get_object", Params={
            "Bucket": BUCKET, "Key": object_key, "ResponseContentType": content_type,
            "ResponseContentDisposition": f'attachment; filename="{filename}"'}, ExpiresIn=DOWNLOAD_TTL)
    else:
        token = sign("download", [object_key, filename, content_type], DOWNLOAD_TTL)
        url = f"{PUBLIC_URL}/api/files/{quote(token)}"
    return {"url": url, "expires_at": now() + DOWNLOAD_TTL}
