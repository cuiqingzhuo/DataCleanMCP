"""Generate development credentials and run the native development stack."""
import argparse
import json
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FILE = ROOT / ".env"


def init():
    users = {secrets.token_urlsafe(32): {"sub": actor, "project": tenant, **options}
             for actor, tenant, options in (
                 ("demo-agent", "class/team-a", {}),
                 ("demo-reviewer", "class/team-a", {"browser": True, "reviewer": True}),
                 ("other-agent", "other/team-b", {}),
                 ("other-reviewer", "other/team-b", {"browser": True, "reviewer": True}),
             )}
    values = {"AUTH_MODE": "dev", "PUBLIC_URL": "http://127.0.0.1:8080",
              "DEV_USERS": "'" + json.dumps(users, separators=(",", ":")) + "'",
              **{name: secrets.token_urlsafe(36) for name in (
                  "SIGNING_SECRET", "APP_DB_ADMIN_PASSWORD", "APP_DB_PASSWORD", "SCHEDULER_DB_PASSWORD", "TEMPORAL_DB_PASSWORD")}}
    try:
        with FILE.open("x", encoding="utf-8", newline="\n") as env:
            env.writelines(f"{name}={value}\n" for name, value in values.items())
    except FileExistsError:
        print(".env 已存在。")
    else:
        print("开发配置已保存到 .env。查看本地演示凭证可运行 python scripts/dev.py credentials。")


def local_values():
    values = {}
    for line in FILE.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            name, _, value = line.partition("=")
            values[name.strip()] = value.strip().removeprefix("'").removesuffix("'")
    return values


def show():
    for token, user in json.loads(local_values()["DEV_USERS"]).items():
        mode = "网页" if user.get("browser") else "MCP"
        print(f"{user['sub']}  {user['project']}  {mode}  {token}")


def run():
    if not (ROOT / "dist" / "gateway.js").is_file():
        raise SystemExit("请先运行 npm ci 和 npm run build。")
    config = local_values()
    if config["AUTH_MODE"] != "dev":
        raise SystemExit("原生启动脚本只用于开发环境。")
    env = {**os.environ, **config}
    env["DATABASE_URL"] = ""
    env["S3_BUCKET"] = ""
    env["BACKEND_URL"] = "http://127.0.0.1:8081"
    commands = [
        [sys.executable, "-m", "uvicorn", "dataclean.api:app", "--host", "127.0.0.1", "--port", "8081", "--no-access-log"],
        [sys.executable, "-m", "dataclean.worker", "local"],
        ["node", "dist/gateway.js"],
    ]
    children = []
    exit_code = 0
    try:
        for command in commands:
            children.append(subprocess.Popen(command, cwd=ROOT, env=env))
        print(f"网页 {config['PUBLIC_URL']}　MCP {config['PUBLIC_URL']}/mcp", flush=True)
        while all(child.poll() is None for child in children):
            time.sleep(0.4)
        exit_code = next(child.returncode for child in children if child.returncode is not None) or 1
    except KeyboardInterrupt:
        pass
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
        for child in children:
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
    return exit_code


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["init", "credentials", "run"])
    command = parser.parse_args().command
    if command == "init":
        init()
    elif not FILE.exists():
        raise SystemExit("请先运行 python scripts/dev.py init。")
    elif command == "credentials":
        show()
    else:
        raise SystemExit(run())
