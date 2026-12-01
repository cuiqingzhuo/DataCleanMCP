import csv
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import jwt
import boto3
from botocore.response import StreamingBody
from botocore.stub import Stubber
from cryptography.hazmat.primitives.asymmetric import rsa
from openpyxl import Workbook
from pydantic import TypeAdapter

from dataclean import auth, db, engine, jobs, schema_export, storage
from dataclean.common import Problem, key, now
from dataclean.contracts import Quality, Rule

ROOT = Path(__file__).resolve().parent.parent
OPTIONS = {"sheet": None, "encoding": "utf-8-sig", "delimiter": ","}


def quiet():
    pass


class EngineTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=os.getenv("DATACLEAN_TEST_TMP"))
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.parquet = self.folder / "input.parquet"

    def run_rules(self, rules, quality=None, suffix=""):
        rules = TypeAdapter(list[Rule]).validate_python(rules)
        output = self.folder / f"output{suffix}.parquet"
        events = self.folder / f"events{suffix}.jsonl"
        report = engine.clean(self.parquet, output, events, [item.model_dump() for item in rules],
                              Quality.model_validate(quality or {}).model_dump(), self.folder, quiet)
        return output, report, [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]

    def test_order_cleaning_is_reproducible(self):
        engine.ingest(ROOT / "examples" / "orders.csv", self.parquet, "csv", OPTIONS, quiet)
        conf = json.loads((ROOT / "examples" / "order-rules.json").read_text(encoding="utf-8"))
        output, report, events = self.run_rules(**conf)
        _, repeated, _ = self.run_rules(**conf, suffix="-repeated")
        self.assertEqual(report, repeated)
        self.assertTrue(report["passed"])
        self.assertEqual((report["rows"], report["dropped"], report["reviews"]), (4, 2, 3))
        self.assertEqual([row["_source_row"] for row in engine.read_rows(output)], [2, 4, 6, 7])
        self.assertTrue(any(row.get("original") == "invalid" for row in events))
        self.assertFalse(any("original" in row for row in report["examples"]))
        path = self.folder / "export.csv"
        engine.export_csv(output, path, quiet)
        with path.open(encoding="utf-8-sig", newline="") as file:
            rows = list(csv.DictReader(file))
        self.assertEqual(rows[0]["order_id"], "00123")
        self.assertEqual(rows[3]["amount"], "-5.00")
        self.assertEqual(rows[3]["description"], "'=A1")

    def test_xlsx_sheet_and_formatted_id(self):
        path = self.folder / "input.xlsx"
        book = Workbook()
        sheet = book.active
        sheet.title = "订单"
        sheet.append(["order_id", "formula"])
        sheet.append([123, "=A1"])
        sheet["A2"].number_format = "00000"
        book.create_sheet("Other")
        book.save(path)
        book.close()
        with self.assertRaises(Problem) as err:
            engine.ingest(path, self.parquet, "xlsx", OPTIONS, quiet)
        self.assertEqual(err.exception.payload["code"], "INVALID_SHEET")
        engine.ingest(path, self.parquet, "xlsx", {**OPTIONS, "sheet": "订单"}, quiet)
        self.assertEqual(list(engine.read_rows(self.parquet)),
                         [{"_source_row": 2, "order_id": "00123", "formula": "=A1"}])

    def test_multiline_source_coordinates_and_composite_keys(self):
        path = self.folder / "input.csv"
        path.write_text('id,group,amount\nA,1,"line\nbreak"\nA,1,x\nA,2,y\n,2,z\n', encoding="utf-8")
        engine.ingest(path, self.parquet, "csv", OPTIONS, quiet)
        rules = [
            {"op": "normalize_nulls", "columns": ["id"]},
            {"op": "deduplicate", "keys": ["id", "group"], "conflict": "keep_last"},
            {"op": "filter", "column": "id", "operator": "not_null"},
        ]
        output, report, _ = self.run_rules(rules, {"max_reviews": 3})
        self.assertEqual([row["_source_row"] for row in engine.read_rows(output)], [4, 5])
        self.assertEqual((report["dropped"], report["reviews"]), (2, 3))

    def test_invalid_column_rejected_before_output(self):
        engine.ingest(ROOT / "examples" / "orders.csv", self.parquet, "csv", OPTIONS, quiet)
        with self.assertRaises(Problem) as err:
            self.run_rules([{"op": "trim", "columns": ["unknown"]}])
        self.assertEqual(err.exception.payload["code"], "INVALID_COLUMN")
        self.assertFalse((self.folder / "output.parquet").exists())

    def test_integer_conversion_survives_sort_and_typed_filter(self):
        path = self.folder / "input.csv"
        path.write_text("id,count\nA,2\nA,2\nB,-1\n", encoding="utf-8")
        engine.ingest(path, self.parquet, "csv", OPTIONS, quiet)
        rules = [
            {"op": "parse_integer", "column": "count"},
            {"op": "deduplicate", "keys": ["id"], "conflict": "review"},
            {"op": "filter", "column": "count", "operator": "gt", "value": "0"},
        ]
        output, report, _ = self.run_rules(rules)
        self.assertTrue(report["passed"])
        self.assertEqual(list(engine.read_rows(output)), [{"_source_row": 2, "id": "A", "count": 2}])


class ReliabilityTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(dir=os.getenv("DATACLEAN_TEST_TMP"))
        self.addCleanup(folder.cleanup)
        for name, value in (("DATA_DIR", Path(folder.name)), ("DATABASE_URL", "")):
            config = patch.object(db, name, value)
            config.start()
            self.addCleanup(config.stop)
        db.init()

    def submit(self, tenant, idem="job-one"):
        with db.transaction(tenant, write=True) as tx:
            return db.submit(tx, tenant, "alice", "clean", {"plan_id": "one"}, idem)["id"]

    def test_expired_attempt_cannot_publish(self):
        tenant = "a/project"
        job = self.submit(tenant)
        first = db.claim(tenant, job)
        with db.transaction(tenant, write=True) as tx:
            tx.run("UPDATE jobs SET lease = ? WHERE id = ?", (now() - 1, job))
        second = db.claim(tenant, job)
        self.assertEqual(second["attempt"], 2)
        self.assertFalse(db.finish(tenant, job, first["fence"], "succeeded",
                                  publish=lambda _: self.fail("stale attempt published")))
        self.assertTrue(db.finish(tenant, job, second["fence"], "succeeded", publish=lambda _: ({}, "one")))
        self.assertFalse(db.finish(tenant, job, second["fence"], "succeeded",
                                  publish=lambda _: self.fail("terminal attempt published twice")))

    def test_cancel_and_publish_are_mutually_exclusive(self):
        tenant = "a/project"
        job = self.submit(tenant)
        active = db.claim(tenant, job)
        self.assertEqual(db.cancel(tenant, job, "alice")["status"], "cancel_requested")
        db.finish(tenant, job, active["fence"], "succeeded", publish=lambda _: self.fail("cancelled job published"))
        self.assertEqual(db.cancel(tenant, job, "alice")["status"], "cancelled")
        queued = self.submit(tenant, "job-two")
        self.assertEqual(db.cancel(tenant, queued, "alice")["status"], "cancelled")
        self.assertIsNone(db.claim(tenant, queued))

    def test_schema_is_current(self):
        self.assertEqual(schema_export.PATH.read_text(encoding="utf-8"), schema_export.render())

    def test_retry_after_object_write_publishes_one_version(self):
        tenant = "a/project"
        source = (ROOT / "examples" / "orders.csv").read_bytes()
        upload_id = key()
        with patch.object(storage, "DATA_DIR", db.DATA_DIR), patch.object(storage, "BUCKET", ""), patch.object(jobs, "TEMP_DIR", db.DATA_DIR):
            incoming = storage.local_path(storage.incoming(upload_id))
            incoming.parent.mkdir(parents=True)
            incoming.write_bytes(source)
            with db.transaction(tenant, write=True) as tx:
                job_id = db.submit(tx, tenant, "alice", "ingest", {**OPTIONS, "upload_id": upload_id,
                    "format": "csv", "size": len(source), "checksum": None, "identity": {}})["id"]
            with patch.object(db, "finish", side_effect=OSError("simulated lost database connection")):
                with self.assertRaises(jobs.RetryWork):
                    jobs.run(tenant, job_id)
            self.assertEqual(len(list(storage.local_path("artifacts").rglob("data.parquet"))), 1)
            with db.transaction(tenant, write=True) as tx:
                self.assertEqual(tx.one("SELECT count(*) n FROM versions")["n"], 0)
                tx.run("UPDATE jobs SET lease = ? WHERE id = ?", (now() - 1, job_id))
            jobs.run(tenant, job_id)
            jobs.run(tenant, job_id)
            with db.transaction(tenant) as tx:
                versions = tx.run("SELECT * FROM versions WHERE job_id = ?", (job_id,)).fetchall()
                self.assertEqual(len(versions), 1)
                self.assertTrue(storage.exists(versions[0]["data_key"]))
                self.assertEqual(db.object_row(tx, "jobs", job_id, tenant)["attempt"], 2)


class AuthenticationTests(unittest.TestCase):
    def test_signed_links_are_scoped_and_expire(self):
        with patch.dict(os.environ, {"SIGNING_SECRET": "a" * 40}):
            token = storage.sign("download", ["some-csv"], 20)
            self.assertEqual(storage.verify("download", token), ["some-csv"])
            with self.assertRaises(Problem):
                storage.verify("upload", token)
            with patch.object(storage, "now", return_value=now() + 21), self.assertRaises(Problem):
                storage.verify("download", token)

    def test_oidc_enforces_audience_and_scope(self):
        private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        issuer = "https://issuer.example/"
        client = SimpleNamespace(get_signing_key_from_jwt=lambda _: SimpleNamespace(key=private.public_key()))
        claims = {"sub": "test-reviewer", "iss": issuer, "aud": auth.RESOURCE, "exp": now() + 30,
                  "scope": "dataclean:use dataclean:review"}
        with (patch.object(auth, "jwks", return_value=client), patch.object(auth, "ISSUER", issuer),
              patch.object(auth, "memberships", return_value={"test-reviewer": {"a/project": "reviewer"}})):
            signed = lambda obj: jwt.encode(obj, private, algorithm="RS256")
            self.assertTrue(auth.oidc_principal(signed(claims)).can_review)
            with self.assertRaises(Problem) as err:
                auth.oidc_principal(signed({**claims, "aud": "https://elsewhere.example"}))
            self.assertEqual(err.exception.status, 401)
            with self.assertRaises(Problem) as err:
                auth.oidc_principal(signed({**claims, "scope": "dataclean:review"}))
            self.assertEqual(err.exception.status, 403)

    def test_s3_source_read_is_pinned_to_the_selected_version(self):
        client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="demo", aws_secret_access_key="demo")
        blob = b"id\n00123\n"
        selected = {"etag": '"version-selected"', "s3_version": "1"}
        requested = {"Bucket": "verify-bucket", "Key": "incoming/demo", "IfMatch": selected["etag"], "VersionId": "1"}
        with Stubber(client) as stub, patch.object(storage, "s3_client", return_value=client), patch.object(storage, "BUCKET", "verify-bucket"):
            stub.add_response("get_object", {"Body": StreamingBody(io.BytesIO(blob), len(blob))}, requested)
            stub.add_client_error("get_object", service_error_code="PreconditionFailed", http_status_code=412,
                                  expected_params=requested)
            with tempfile.TemporaryDirectory(dir=os.getenv("DATACLEAN_TEST_TMP")) as folder:
                destination = Path(folder) / "source.csv"
                storage.read_object("incoming/demo", destination, quiet, identity=selected, limit=len(blob))
                self.assertEqual(destination.read_bytes(), blob)
                with self.assertRaises(Problem) as err:
                    storage.read_object("incoming/demo", destination, quiet, identity=selected, limit=len(blob))
                self.assertEqual(err.exception.payload["code"], "UPLOAD_CHANGED")
            stub.assert_no_pending_responses()


if __name__ == "__main__":
    unittest.main()
