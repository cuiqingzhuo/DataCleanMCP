"""Run the end-to-end clients against the development deployment."""
import argparse
import json
import os
import shutil
import subprocess
import time
from pathlib import Path

import httpx

from dev import ROOT, local_values


def validate_inspector(base, token):
    npm = shutil.which("npx.cmd") or shutil.which("npx")
    if not npm:
        raise SystemExit("npx is required")
    start = [npm, "--yes", "@modelcontextprotocol/inspector", "--cli", base + "/mcp", "--transport", "http",
             "--header", "Authorization: Bearer " + token]
    for method, args in (("tools/list", []),
                         ("tools/call", ["--tool-name", "begin_upload", "--tool-arg", "filename=inspector.csv",
                                         "--tool-arg", "format=csv", "--tool-arg", "size=20"])):
        call = subprocess.run([*start, "--method", method, *args], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
        if call.returncode:
            print((call.stdout + call.stderr).replace(token, "[redacted]")[-3500:])
            return call.returncode
        if method == "tools/list":
            if "plan_cleaning" not in call.stdout or "export_data" not in call.stdout:
                raise RuntimeError("Inspector tools/list returned an unexpected result")
        elif "upload_id" not in call.stdout:
            raise RuntimeError("Inspector tools/call returned an unexpected result")
        print(f"MCP Inspector {method} passed")
    return 0


def inspector_flow(base, users, path):
    node = shutil.which("node") or "node"
    token = users["demo-agent"]
    command = [node, str(path.resolve()), "--cli", base + "/mcp", "--transport", "http",
               "--header", "Authorization: Bearer " + token]

    def rpc(method, *options):
        result = subprocess.run([*command, "--method", method, *options], cwd=ROOT,
                                capture_output=True, text=True, encoding="utf-8", timeout=25)
        if result.returncode:
            raise RuntimeError((result.stderr + result.stdout).replace(token, "[redacted]")[:1500])
        return json.loads(result.stdout)

    def tool(name, args):
        result = rpc("tools/call", "--tool-name", name, "--tool-args-json", json.dumps(args, ensure_ascii=False))
        if result.get("isError"):
            raise RuntimeError(f"{name} failed with {result.get('structuredContent', {}).get('code')}")
        return result.get("structuredContent") or json.loads(result["content"][0]["text"])

    def wait(job):
        for _ in range(25):
            current = tool("get_job_status", {"job_id": job["job_id"]})
            if current["status"] == "succeeded":
                return current
            if current["status"] not in ("queued", "running"):
                raise RuntimeError(f"Job reached status {current['status']}")
            time.sleep(0.75)
        raise RuntimeError("Job timed out")

    assert len(rpc("tools/list")["tools"]) == 9
    source = (ROOT / "examples" / "orders.csv").read_bytes()
    grant = tool("begin_upload", {"filename": "orders.csv", "format": "csv", "size": len(source)})
    httpx.put(grant["upload_url"], content=source, headers=grant["upload_headers"]).raise_for_status()
    original = wait(tool("finish_upload", {"upload_id": grant["upload_id"]}))["result"]
    version = {k: original[k] for k in ("dataset_id", "version_id")}
    assert wait(tool("profile_data", version))["result"]["source_rows"] == 6
    options = json.loads((ROOT / "examples" / "order-rules.json").read_text(encoding="utf-8"))
    plan = wait(tool("plan_cleaning", {**version, **options}))["result"]
    assert plan["preview"]["dropped"] == 2
    with httpx.Client(base_url=base, headers={"origin": base}, timeout=15) as browser:
        browser.post("/api/session", json={"token": users["demo-reviewer"]}).raise_for_status()
        browser.post(f"/api/plans/{plan['plan_id']}/confirm",
                     json={"rules_digest": plan["rules_digest"]}).raise_for_status()
        from uuid import uuid4
        clean = wait(tool("clean_data", {"plan_id": plan["plan_id"], "idempotency_key": str(uuid4())}))
        version["version_id"] = clean["result_version_id"]
        assert tool("validate_data", {**version, "ruleset_version": "orders-v1"})["passed"]
        exported = tool("export_data", version)
        if "job_id" in exported:
            exported = wait(exported)["result"]
        browser.get(exported["download_url"]).raise_for_status()
        response = browser.get(f"/api/artifacts/{version['version_id']}/csv").raise_for_status()
        csv = browser.get(response.json()["url"]).raise_for_status().text
        assert "00123,2026-06-05,12.30" in csv and "'=A1" in csv
    print("MCP Inspector full order workflow passed")
    return 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["mcp", "benchmark", "inspector"])
    parser.add_argument("--base", help="base URL of the dev deployment")
    parser.add_argument("--large", type=Path, help="directory with benchmark_inputs.py outputs")
    parser.add_argument("--report", type=Path, help="benchmark JSON output filename")
    parser.add_argument("--inspector-js", type=Path, help="Inspector bin JS path for the full workflow")
    args = parser.parse_args()
    values = local_values()
    users = {item["sub"]: token for token, item in json.loads(values["DEV_USERS"]).items()}
    base = args.base or values["PUBLIC_URL"]
    env = {**os.environ, "DATACLEAN_TEST_BASE": base, "DATACLEAN_TEST_AGENT": users["demo-agent"],
           "DATACLEAN_TEST_OTHER": users["other-agent"], "DATACLEAN_TEST_REVIEWER": users["demo-reviewer"],
           "DATACLEAN_TEST_OTHER_REVIEWER": users["other-reviewer"]}
    if args.report:
        env["DATACLEAN_BENCH_REPORT"] = str(args.report.resolve())
    if args.mode == "inspector":
        if args.inspector_js:
            return inspector_flow(base, users, args.inspector_js)
        return validate_inspector(base, users["demo-agent"])
    node = shutil.which("node") or "node"
    if args.mode == "mcp":
        command = [node, "--test", "tests/mcp.test.mjs"]
    else:
        command = [node, "scripts/benchmark.mjs", *([str(args.large.resolve())] if args.large else [])]
    return subprocess.call(command, cwd=ROOT, env=env)


if __name__ == "__main__":
    raise SystemExit(main())
