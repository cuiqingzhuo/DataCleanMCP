import hashlib
import json
import os
import time
import uuid
from pathlib import Path


class Problem(Exception):
    def __init__(self, code, message, status=400, retryable=False, field=None):
        super().__init__(message)
        self.status = status
        self.payload = {"code": code, "message": message, "retryable": retryable, "field": field}


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def file_digest(path):
    with open(path, "rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def key():
    return str(uuid.uuid4())


def missing():
    return Problem("NOT_FOUND", "对象不存在或当前身份无权访问。", 404)


DATA_DIR = Path(os.getenv("DATA_DIR", ".data")).resolve()
TEMP_DIR = Path(os.getenv("TEMP_DIR", str(DATA_DIR / "work"))).resolve()
MAX_CSV = int(os.getenv("MAX_CSV_BYTES", 100 * 1024**2))
MAX_XLSX = int(os.getenv("MAX_XLSX_BYTES", 20 * 1024**2))
MAX_XLSX_EXPANDED = int(os.getenv("MAX_XLSX_EXPANDED_BYTES", 512 * 1024**2))
MAX_ROWS = int(os.getenv("MAX_ROWS", 2_000_000))
MAX_COLUMNS = int(os.getenv("MAX_COLUMNS", 256))
ENGINE_VERSION = "1"
TERMINAL = ("succeeded", "rejected", "failed", "cancelled")


def now():
    return time.time()
