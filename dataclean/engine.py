import csv
import hashlib
import json
import operator
import os
import re
import zipfile
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext
from itertools import islice
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from openpyxl import load_workbook
from openpyxl.xml import DEFUSEDXML

from .common import ENGINE_VERSION, MAX_COLUMNS, MAX_ROWS, MAX_XLSX_EXPANDED, Problem, digest, encode

SOURCE = "_source_row"
BATCH = 2048
FIELD_LIMIT = 256 * 1024
COMPARE = {"eq": operator.eq, "ne": operator.ne, "lt": operator.lt, "lte": operator.le,
           "gt": operator.gt, "gte": operator.ge}
csv.field_size_limit(FIELD_LIMIT)


def checked_rows(rows):
    header = next(rows, None)
    if not header:
        raise Problem("EMPTY_FILE", "文件缺少表头。")
    _, values = header
    names = [value.strip() if isinstance(value, str) else "" for value in values]
    if (len(names) > MAX_COLUMNS or len(set(names)) != len(names)
            or any(not name or len(name) > 128 or name == SOURCE or not name.isprintable() for name in names)):
        raise Problem("INVALID_HEADER", "列名必须非空、可打印、唯一，且不可占用源行号字段。", field="header")

    def records():
        for count, (line, values) in enumerate(rows, 1):
            if count > MAX_ROWS or len(values) != len(names):
                raise Problem("INVALID_ROW", f"源行 {line} 列数不一致或已超出行数上限。", field="row")
            if any(value is not None and ("\x00" in value or len(value) > FIELD_LIMIT) for value in values):
                raise Problem("INVALID_CELL", f"源行 {line} 有过长或无效的单元格。", field="row")
            yield {SOURCE: line, **dict(zip(names, values))}

    return pa.schema([(SOURCE, pa.int64()), *((name, pa.string()) for name in names)]), records()


def csv_rows(path, options):
    with path.open(encoding=options["encoding"], newline="") as source:
        reader = csv.reader(source, delimiter=options["delimiter"], strict=True)
        try:
            while True:
                line = reader.line_num + 1
                row = next(reader, None)
                if row is None:
                    return
                yield line, row
        except (UnicodeError, csv.Error) as exc:
            raise Problem("INVALID_CSV", f"源行 {reader.line_num or 1} 的 CSV 编码或结构无效。", field="file") from exc


def cell_text(cell):
    value = cell.value
    if type(value) is int and re.fullmatch(r"0{2,128}", cell.number_format):
        return str(value).zfill(len(cell.number_format))
    if isinstance(value, (date, datetime)):
        return value.date().isoformat() if isinstance(value, datetime) and value.time() == datetime.min.time() else value.isoformat()
    return str(value) if value is not None else None


def xlsx_rows(path, options):
    if not DEFUSEDXML:
        raise RuntimeError("defusedxml is required")
    try:
        with zipfile.ZipFile(path) as archive:
            entries = archive.infolist()
            if len(entries) > 10_000 or sum(entry.file_size for entry in entries) > MAX_XLSX_EXPANDED:
                raise Problem("XLSX_LIMIT", "XLSX 解压体积或条目数超过限制。", field="file")
        workbook = load_workbook(path, read_only=True, data_only=False, keep_links=False)
        try:
            sheet = options.get("sheet")
            if sheet is None and len(workbook.sheetnames) == 1:
                sheet = workbook.sheetnames[0]
            if sheet not in workbook.sheetnames:
                raise Problem("INVALID_SHEET", "请指定文件中存在的工作表。", field="sheet")
            worksheet = workbook[sheet]
            if (worksheet.max_row or 0) > MAX_ROWS + 1 or (worksheet.max_column or 0) > MAX_COLUMNS:
                raise Problem("XLSX_LIMIT", "工作表的行数或列数超过限制。", field="sheet")
            worksheet.reset_dimensions()
            width = None
            for line, cells in enumerate(worksheet.iter_rows(), 1):
                if len(cells) > MAX_COLUMNS or line > MAX_ROWS + 1:
                    raise Problem("XLSX_LIMIT", "工作表的行数或列数超过限制。", field="sheet")
                row = [cell_text(cell) for cell in cells]
                if width is None:
                    while row and row[-1] is None:
                        row.pop()
                    width = len(row)
                if len(row) > width and all(value is None for value in row[width:]):
                    row = row[:width]
                yield line, row + [None] * (width - len(row))
        finally:
            workbook.close()
    except Problem:
        raise
    except (ValueError, KeyError, TypeError, zipfile.BadZipFile, OSError, SyntaxError) as exc:
        raise Problem("INVALID_XLSX", "XLSX 文件结构无效或读取失败。", field="file") from exc
    except Exception as exc:
        if exc.__class__.__module__.startswith(("defusedxml", "xml.", "openpyxl.")):
            raise Problem("INVALID_XLSX", "XLSX 包含无法读取的内容。", field="file") from exc
        raise


def batches(rows):
    while block := list(islice(rows, BATCH)):
        yield block


def write_rows(path, schema, rows, tick):
    checksum = hashlib.sha256()
    count = 0
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        for block in batches(iter(rows)):
            writer.write_table(pa.Table.from_pylist(block, schema=schema))
            for row in block:
                checksum.update((encode(row) + "\n").encode())
            count += len(block)
            tick()
    return count, checksum.hexdigest()


def ingest(source, output, fmt, options, tick):
    if fmt == "csv" and options.get("sheet"):
        raise Problem("INVALID_SHEET", "CSV 不支持指定工作表。", field="sheet")
    rows = csv_rows(source, options) if fmt == "csv" else xlsx_rows(source, options)
    try:
        schema, records = checked_rows(rows)
        count, _ = write_rows(output, schema, records, tick)
        return {"rows": count, "columns": schema.names[1:]}
    finally:
        rows.close()


def read_rows(path):
    with pq.ParquetFile(path) as data:
        for batch in data.iter_batches(batch_size=BATCH):
            yield from batch.to_pylist()


def database(work):
    con = duckdb.connect(config={"temp_directory": str((work / "duckdb-tmp").resolve()),
                                  "memory_limit": os.getenv("DUCKDB_MEMORY", "256MB"),
                                  "max_temp_directory_size": os.getenv("DUCKDB_TEMP_LIMIT", "2GB"),
                                  "threads": os.getenv("DUCKDB_THREADS", "2")})
    con.execute("SET enable_external_access = false")
    return con


INTEGER = re.compile(r"[+-]?(?:0|[1-9][0-9]*)")
DECIMAL = re.compile(r"[+-]?[0-9]{1,38}(?:\.[0-9]{1,38})?")
AMBIGUOUS = re.compile(r"(0?[1-9]|1[0-2])/(0?[1-9]|1[0-2])/[0-9]{4}")
LEADING_ZERO = re.compile(r"[+-]?0[0-9]+")
NULL_LIKE = {"", "NULL", "N/A"}
DATE_FORMATS = {
    "%Y-%m-%d": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}"),
    "%Y/%m/%d": re.compile(r"[0-9]{4}/[0-9]{2}/[0-9]{2}"),
    "%d/%m/%Y": re.compile(r"[0-9]{2}/[0-9]{2}/[0-9]{4}"),
    "%m/%d/%Y": re.compile(r"[0-9]{2}/[0-9]{2}/[0-9]{4}"),
}


def profile(path, sample_size, work, tick):
    schema = pq.read_schema(path)
    names = schema.names[1:]
    stats = {name: Counter() for name in names}
    with database(work) as con:
        con.execute("CREATE TABLE sample (signature VARCHAR)")
        count = 0
        for block in batches(iter(islice(read_rows(path), sample_size))):
            signatures = []
            for row in block:
                signatures.append((digest([row[name] for name in names]),))
                for name in names:
                    value = row[name]
                    counters = stats[name]
                    if value is None or str(value) in NULL_LIKE:
                        counters["null_like"] += 1
                        continue
                    text = str(value)
                    for label, pattern in (("integer", INTEGER), ("decimal", DECIMAL), ("date_ambiguous", AMBIGUOUS), ("leading_zero", LEADING_ZERO)):
                        if pattern.fullmatch(text):
                            counters[label] += 1
                    try:
                        date.fromisoformat(text)
                        counters["date_iso"] += 1
                    except ValueError:
                        pass
            con.executemany("INSERT INTO sample VALUES (?)", signatures)
            count += len(block)
            tick()
        duplicates, extra = con.execute(
            "SELECT count(*), coalesce(sum(n - 1), 0) FROM (SELECT count(*) n FROM sample GROUP BY signature HAVING n > 1)"
        ).fetchone()
    columns = []
    for name in names:
        counts = stats[name]
        non_null = count - counts["null_like"]
        candidate = str(schema.field(name).type)
        if candidate == "string" and non_null and not counts["leading_zero"]:
            candidate = next((kind for kind, label in (("date", "date_iso"), ("integer", "integer"),
                                                        ("decimal", "decimal")) if counts[label] == non_null), "string")
        columns.append({"name": name, "candidate": candidate, "null_like": counts["null_like"],
                        "ambiguous_dates": counts["date_ambiguous"], "leading_zero": counts["leading_zero"]})
    examples = [{SOURCE: row[SOURCE], **{name: None if row[name] is None else "•••" for name in names}}
                for row in islice(read_rows(path), min(5, count))]
    return {"sample_method": "first_rows", "sample_size": count, "source_rows": pq.ParquetFile(path).metadata.num_rows,
            "columns": columns, "duplicate_groups": duplicates, "duplicate_rows": extra, "examples": examples}


def parse(value, rule):
    if value is None:
        return None
    op = rule["op"]
    if op == "parse_date":
        fmt = rule["format"]
        if not DATE_FORMATS[fmt].fullmatch(value):
            raise ValueError("invalid date format")
        return datetime.strptime(value, fmt).date()
    if op == "parse_integer":
        if not INTEGER.fullmatch(value) or len(value) > 20:
            raise ValueError("invalid integer")
        result = int(value)
        if not -(2**63) <= result < 2**63:
            raise ValueError("out of range")
        return result
    scale = rule["scale"]
    if rule["decimal_separator"] == ",":
        if "." in value:
            raise ValueError("unexpected separator")
        value = value.replace(",", ".")
    if not DECIMAL.fullmatch(value):
        raise ValueError("invalid decimal")
    with localcontext() as context:
        context.prec = 38
        number = Decimal(value)
        fixed = number.quantize(Decimal(1).scaleb(-scale))
        if number != fixed:
            raise ValueError("invalid precision")
        return fixed.copy_abs() if fixed.is_zero() else fixed


def convert(value, dtype):
    if value is None or pa.types.is_string(dtype):
        return value
    if pa.types.is_integer(dtype):
        return parse(str(value), {"op": "parse_integer"})
    if pa.types.is_date(dtype):
        return parse(value, {"op": "parse_date", "format": "%Y-%m-%d"})
    return parse(value, {"op": "parse_decimal", "scale": dtype.scale, "decimal_separator": "."})


def compile_plan(schema, rules, quality, con):
    types = {field.name: field.type for field in schema if field.name != SOURCE}
    steps = []
    for i, rule in enumerate(rules):
        op = rule["op"]
        field = f"rules.{i}"
        names = rule.get("columns", rule.get("keys", [rule.get("column")]))
        if len(set(names)) != len(names) or any(name not in types for name in names):
            raise Problem("INVALID_COLUMN", "规则引用了不存在或重复的列。", field=field)
        if op in {"trim", "normalize_nulls", "parse_integer", "parse_decimal", "parse_date"}:
            if any(not pa.types.is_string(types[name]) for name in names):
                raise Problem("RULE_CONFLICT", "文本规则需要在对应列类型转换前执行。", field=field)
        column = rule.get("column")
        if op == "parse_integer":
            types[column] = pa.int64()
        elif op == "parse_decimal":
            types[column] = pa.decimal128(38, rule["scale"])
        elif op == "parse_date":
            types[column] = pa.date32()
        literal = None
        if op == "filter":
            expects_value = rule["operator"] in COMPARE
            if (rule["value"] is not None) != expects_value:
                raise Problem("INVALID_FILTER", "比较运算需要 value，空值判断无需 value。", field=field)
            try:
                literal = convert(rule["value"], types[column])
            except (ValueError, InvalidOperation) as exc:
                raise Problem("INVALID_FILTER", "筛选值与此步骤的列类型不匹配。", field=field) from exc
        steps.append((rule, dict(types), literal))
    checks = []
    for i, check in enumerate(quality["checks"]):
        kind = check["check"]
        names = check["columns"]
        field = f"quality.checks.{i}"
        if len(set(names)) != len(names) or any(name not in types for name in names):
            raise Problem("INVALID_COLUMN", "质量检查引用了不存在或重复的列。", field=field)
        pattern = check["pattern"]
        minimum, maximum = check["minimum"], check["maximum"]
        if kind == "regex" and pattern is None or kind != "regex" and pattern is not None:
            raise Problem("INVALID_QUALITY", "仅 regex 检查接受 pattern，且该字段必填。", field=field)
        if kind == "range":
            if minimum is None and maximum is None or any(pa.types.is_string(types[name]) for name in names):
                raise Problem("INVALID_QUALITY", "range 需要已转换的列和至少一个边界。", field=field)
        elif minimum is not None or maximum is not None:
            raise Problem("INVALID_QUALITY", "仅 range 检查接受边界。", field=field)
        try:
            bounds = {name: (convert(minimum, types[name]), convert(maximum, types[name])) for name in names}
            if any(lo is not None and hi is not None and lo > hi for lo, hi in bounds.values()):
                raise ValueError("range")
            if kind == "regex":
                con.execute("SELECT regexp_full_match('', ?)", [pattern]).fetchone()
        except (ValueError, InvalidOperation, duckdb.InvalidInputException) as exc:
            raise Problem("INVALID_QUALITY", "质量检查的表达式或边界无效。", field=field) from exc
        checks.append((check, bounds))
    return pa.schema([(SOURCE, pa.int64()), *types.items()]), steps, checks


class Events:
    def __init__(self, stream):
        self.stream = stream
        self.counts = Counter()
        self.reviews = 0
        self.dropped = 0
        self.blocking = Counter()
        self.examples = []
        self.drop_examples = []
        self.review_examples = []
        self.impact = hashlib.sha256()

    def add(self, step, event, row, **details):
        public = {"step": step, "event": event, "source_row": row[SOURCE], **{
            name: value for name, value in details.items() if name != "original"}}
        private = {**public, **({"original": details["original"]} if "original" in details else {})}
        self.stream.write(encode(private) + "\n")
        self.impact.update((encode(private) + "\n").encode())
        self.counts[f"{step}:{event}"] += 1
        if len(self.examples) < 30:
            self.examples.append(public)
        if event == "dropped":
            self.dropped += 1
            if len(self.drop_examples) < 30:
                self.drop_examples.append(public)
        if event == "review":
            self.reviews += 1
            if len(self.review_examples) < 30:
                self.review_examples.append(public)
        if event == "blocked":
            self.blocking[step] += 1


def row_rule(rows, step, rule, literal, events, tick):
    op = rule["op"]
    for index, row in enumerate(rows):
        if index % BATCH == 0:
            tick()
        if op == "filter":
            original = row[rule["column"]]
            comparison = rule["operator"]
            if comparison == "is_null":
                keep = original is None
            elif comparison == "not_null":
                keep = original is not None
            else:
                keep = original is not None and COMPARE[comparison](original, literal)
            if not keep:
                events.add(step, "dropped", row, column=rule["column"])
                continue
        else:
            for name in rule.get("columns", [rule.get("column")]):
                original = row[name]
                if original is None:
                    continue
                try:
                    if op == "trim":
                        value = original.strip()
                    elif op == "normalize_nulls":
                        value = None if original in rule["values"] else original
                    else:
                        value = parse(original, rule)
                except (ValueError, InvalidOperation):
                    value = None
                    events.add(step, "review", row, column=name, reason="parse_failed", original=original)
                if value != original:
                    events.add(step, "changed", row, column=name)
                    row[name] = value
        yield row


def stage_rows(con, name, rows, keys, tick):
    con.execute(f"CREATE TABLE {name} (line BIGINT, group_key VARCHAR, signature VARCHAR, payload VARCHAR)")
    for block in batches(iter(rows)):
        def staged(row):
            values = [row[key] for key in keys]
            group = encode(values) if None not in values else None
            payload = encode(row)
            return row[SOURCE], group, digest({k: v for k, v in row.items() if k != SOURCE}), payload

        columns = list(zip(*(staged(row) for row in block)))
        arrow = pa.table(dict(zip(("line", "group_key", "signature", "payload"), columns)))
        con.register("row_batch", arrow)
        try:
            con.execute(f"INSERT INTO {name} SELECT * FROM row_batch")
        finally:
            con.unregister("row_batch")
        tick()


def deduplicate(con, name, rows, step, rule, types, events, tick):
    stage_rows(con, name, rows, rule["keys"], tick)
    ordering = "DESC" if rule["conflict"] == "keep_last" else "ASC"
    result = con.execute(f"""
        SELECT payload, group_key, n, has_conflict, first_line FROM (
          SELECT *, count(*) OVER peers n, min(signature) OVER peers <> max(signature) OVER peers has_conflict,
                 first_value(line) OVER (PARTITION BY group_key ORDER BY line {ordering}) first_line
          FROM {name} WINDOW peers AS (PARTITION BY group_key)
        ) ORDER BY line
    """)
    try:
        while batch := result.fetchmany(BATCH):
            for payload, group, count, conflict, first_line in batch:
                raw = json.loads(payload)
                row = {SOURCE: raw[SOURCE], **{column: convert(raw[column], dtype) for column, dtype in types.items()}}
                if group is None:
                    events.add(step, "review", row, reason="null_key", columns=rule["keys"])
                elif count > 1:
                    if conflict:
                        events.add(step, "review", row, reason="conflicting_key", kept_source_row=first_line, original=raw)
                    if row[SOURCE] != first_line and (not conflict or rule["conflict"] != "review"):
                        events.add(step, "dropped", row, kept_source_row=first_line, columns=rule["keys"])
                        continue
                yield row
            tick()
    finally:
        con.execute(f"DROP TABLE {name}")


def verify_quality(path, con, checks, events, tick):
    for index, (check, bounds) in enumerate(checks):
        step = f"quality.{index}"
        event = "blocked" if check["severity"] == "block" else "review"
        kind = check["check"]
        names = check["columns"]
        if kind == "unique":
            stage_rows(con, "quality_rows", read_rows(path), names, tick)
            result = con.execute("""
                SELECT line FROM (SELECT line, count(*) OVER (PARTITION BY group_key) n
                FROM quality_rows WHERE group_key IS NOT NULL) WHERE n > 1 ORDER BY line
            """)
            while batch := result.fetchmany(BATCH):
                for (line,) in batch:
                    events.add(step, event, {SOURCE: line}, reason=kind, columns=names)
                tick()
            con.execute("DROP TABLE quality_rows")
            continue
        for block in batches(iter(read_rows(path))):
            for name in names:
                values = [row[name] for row in block]
                lo, hi = bounds[name]
                if kind == "regex":
                    vals = [str(value) if value is not None else None for value in values]
                    invalid = [idx - 1 for (idx,) in con.execute(
                        "SELECT idx FROM unnest(?) WITH ORDINALITY AS a(val, idx) WHERE NOT regexp_full_match(val, ?) ORDER BY idx",
                        [vals, check["pattern"]]).fetchall()]
                elif kind == "range":
                    invalid = [idx for idx, value in enumerate(values) if value is not None and (
                        (lo is not None and value < lo) or (hi is not None and value > hi))]
                else:
                    invalid = [idx for idx, value in enumerate(values) if value is None or value == ""]
                for idx in invalid:
                    events.add(step, event, block[idx], reason=kind, column=name)
            tick()


def clean(source, output, event_path, rules, quality, work, tick):
    before = pq.ParquetFile(source).metadata.num_rows
    with database(work) as con, event_path.open("w", encoding="utf-8", newline="\n") as stream:
        schema, steps, checks = compile_plan(pq.read_schema(source), rules, quality, con)
        events = Events(stream)
        rows = read_rows(source)
        for index, (rule, types, literal) in enumerate(steps):
            step = f"rules.{index}"
            if rule["op"] == "deduplicate":
                # Fully consume the previous streaming query before reusing this connection.
                stage = work / f"step-{index}.parquet"
                step_schema = pa.schema([(SOURCE, pa.int64()), *types.items()])
                write_rows(stage, step_schema, deduplicate(con, f"dedup_{index}", rows, step, rule, types, events, tick), tick)
                rows = read_rows(stage)
            else:
                rows = row_rule(rows, step, rule, literal, events, tick)
        count, contents = write_rows(output, schema, rows, tick)
        verify_quality(output, con, checks, events, tick)
        if count < quality["min_rows"]:
            events.blocking["min_rows"] += 1
        if events.reviews > quality["max_reviews"]:
            events.blocking["max_reviews"] += 1
        return {"engine_version": ENGINE_VERSION, "ruleset_version": quality["version"], "rows_before": before,
                "rows": count, "dropped": events.dropped, "reviews": events.reviews, "blocking": dict(events.blocking),
                "passed": not events.blocking, "rule_hits": dict(events.counts), "examples": events.examples,
                "dropped_examples": events.drop_examples, "review_examples": events.review_examples,
                "impact_digest": digest([contents, events.impact.hexdigest()]),
                "csv_formula_escape": "对可触发电子表格公式的文本前置单引号，类型化数值保持原样。"}


def safe_cell(value):
    if isinstance(value, str) and (value[:1] in ("\t", "\r", "\n") or value.lstrip()[:1] in ("=", "+", "-", "@", "＝", "＋", "－", "＠")):
        return "'" + value
    return value


def export_csv(source, output, tick):
    names = pq.read_schema(source).names[1:]
    with output.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow([safe_cell(name) for name in names])
        for block in batches(iter(read_rows(source))):
            writer.writerows([[safe_cell(row[name]) for name in names] for row in block])
            tick()
