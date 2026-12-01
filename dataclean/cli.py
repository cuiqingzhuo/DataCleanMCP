import argparse
import json
from pathlib import Path

from pydantic import TypeAdapter

from . import engine
from .common import MAX_CSV, MAX_XLSX, Problem, encode
from .contracts import FinishUpload, Quality, Rule


def main():
    parser = argparse.ArgumentParser(description="Run the DataClean engine on a local data file.")
    parser.add_argument("input", type=Path)
    parser.add_argument("rules", type=Path)
    parser.add_argument("output", type=Path, help="a new directory for Parquet and quality artifacts")
    parser.add_argument("--sheet")
    parser.add_argument("--encoding", default="utf-8-sig")
    parser.add_argument("--delimiter", default=",")
    args = parser.parse_args()
    fmt = args.input.suffix.lower().lstrip(".")
    if fmt not in ("csv", "xlsx") or args.input.stat().st_size > (MAX_CSV if fmt == "csv" else MAX_XLSX):
        parser.error("input must be a CSV or XLSX within the configured limit")
    conf = json.loads(args.rules.read_text(encoding="utf-8"))
    adapter = TypeAdapter(list[Rule])
    rules = adapter.dump_python(adapter.validate_python(conf["rules"]), mode="json")
    quality = Quality.model_validate(conf.get("quality", {})).model_dump(mode="json")
    opts = FinishUpload(upload_id="00000000-0000-0000-0000-000000000000", sheet=args.sheet,
                        encoding=args.encoding, delimiter=args.delimiter).model_dump(mode="json")
    args.output.mkdir()
    tick = lambda: None
    source = args.output / "input.parquet"
    result = args.output / "output.parquet"
    try:
        engine.ingest(args.input, source, fmt, opts, tick)
        report = engine.clean(source, result, args.output / "review-and-lineage.jsonl", rules, quality, args.output, tick)
        (args.output / "quality.json").write_text(encode(report), encoding="utf-8")
        if report["passed"]:
            engine.export_csv(result, args.output / "cleaned.csv", tick)
        print(encode(report))
        return 0 if report["passed"] else 2
    except Problem as error:
        print(encode(error.payload))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
