from typing import Annotated, Generic, Literal, TypeVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

class Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


Column = Annotated[str, StringConstraints(min_length=1, max_length=128)]
Columns = Annotated[list[Column], Field(min_length=1, max_length=32)]
HexDigest = Annotated[str, StringConstraints(pattern=r"^[0-9a-fA-F]{64}$")]


class Trim(Model):
    op: Literal["trim"]
    columns: Columns


class NormalizeNulls(Model):
    op: Literal["normalize_nulls"]
    columns: Columns
    values: list[Annotated[str, StringConstraints(max_length=128)]] = Field(default_factory=lambda: ["", "NULL", "N/A"], max_length=32)


class ParseDecimal(Model):
    op: Literal["parse_decimal"]
    column: Column
    scale: int = Field(default=2, ge=0, le=12)
    decimal_separator: Literal[".", ","] = "."


class ParseDate(Model):
    op: Literal["parse_date"]
    column: Column
    format: Literal["%Y-%m-%d", "%Y/%m/%d", "%d/%m/%Y", "%m/%d/%Y"]


class ParseInteger(Model):
    op: Literal["parse_integer"]
    column: Column


class Deduplicate(Model):
    op: Literal["deduplicate"]
    keys: Columns
    conflict: Literal["keep_first", "keep_last", "review"]


class Filter(Model):
    op: Literal["filter"]
    column: Column
    operator: Literal["eq", "ne", "lt", "lte", "gt", "gte", "is_null", "not_null"]
    value: Annotated[str, StringConstraints(max_length=1024)] | None = None


Rule = Annotated[Trim | NormalizeNulls | ParseDecimal | ParseDate | ParseInteger | Deduplicate | Filter, Field(discriminator="op")]


class QualityCheck(Model):
    check: Literal["not_null", "unique", "regex", "range"]
    columns: Columns
    severity: Literal["block", "review"] = "block"
    pattern: Annotated[str, StringConstraints(max_length=128)] | None = None
    minimum: Annotated[str, StringConstraints(max_length=64)] | None = None
    maximum: Annotated[str, StringConstraints(max_length=64)] | None = None


class Quality(Model):
    version: str = Field(default="1", min_length=1, max_length=64)
    max_reviews: int = Field(default=0, ge=0)
    min_rows: int = Field(default=1, ge=0)
    checks: list[QualityCheck] = Field(default_factory=list, max_length=32)


class BeginUpload(Model):
    filename: str = Field(min_length=1, max_length=255)
    size: int = Field(ge=1)
    format: Literal["csv", "xlsx"]
    sha256: HexDigest | None = None


class FinishUpload(Model):
    upload_id: UUID
    sheet: str | None = Field(default=None, min_length=1, max_length=128)
    encoding: Literal["utf-8", "utf-8-sig", "gb18030"] = "utf-8-sig"
    delimiter: Literal[",", ";", "\t", "|"] = ","


class Version(Model):
    dataset_id: UUID
    version_id: UUID


class Profile(Version):
    sample_size: int = Field(default=1000, ge=1, le=20_000)


class Plan(Version):
    rules: list[Rule] = Field(min_length=1, max_length=32)
    quality: Quality = Field(default_factory=Quality)


class Clean(Model):
    plan_id: UUID
    idempotency_key: str = Field(min_length=1, max_length=128)


class Job(Model):
    job_id: UUID


class Validate(Version):
    ruleset_version: str = Field(min_length=1, max_length=64)


class Export(Version):
    format: Literal["csv"] = "csv"


class Confirm(Model):
    rules_digest: HexDigest


class ErrorOutput(Model):
    code: str
    message: str
    retryable: bool
    field: str | None


class UploadOutput(Model):
    upload_id: UUID
    upload_url: str
    upload_headers: dict[str, str]
    allowed_size: int
    expires_at: float


class IngestResult(Model):
    dataset_id: UUID
    version_id: UUID
    rows: int
    columns: list[str]
    sha256: HexDigest


class ColumnProfile(Model):
    name: str
    candidate: str
    null_like: int
    ambiguous_dates: int
    leading_zero: int


class ProfileResult(Model):
    dataset_id: UUID
    version_id: UUID
    sample_method: Literal["first_rows"]
    sample_size: int
    source_rows: int
    columns: list[ColumnProfile]
    duplicate_groups: int
    duplicate_rows: int
    examples: list[dict[str, int | str | None]]


class ImpactEvent(Model):
    step: str
    event: Literal["changed", "dropped", "review", "blocked"]
    source_row: int
    column: str | None = None
    columns: list[str] | None = None
    reason: str | None = None
    kept_source_row: int | None = None


class Impact(Model):
    engine_version: str
    ruleset_version: str
    rows_before: int
    rows: int
    dropped: int
    reviews: int
    blocking: dict[str, int]
    passed: bool
    rule_hits: dict[str, int]
    examples: list[ImpactEvent]
    dropped_examples: list[ImpactEvent]
    review_examples: list[ImpactEvent]
    impact_digest: HexDigest
    csv_formula_escape: str


class Configuration(Model):
    rules: list[Rule]
    quality: Quality


class PlanResult(Model):
    plan_id: UUID
    dataset_id: UUID
    version_id: UUID
    rules_digest: HexDigest
    engine_version: str
    configuration: Configuration
    preview: Impact
    review_required: bool
    confirmed_by: str | None
    confirmed_at: float | None
    review_url: str


class CleanResult(Impact):
    dataset_id: UUID
    input_version_id: UUID
    result_version_id: UUID
    plan_id: UUID
    rules_digest: HexDigest
    processed_at: float
    actor: str
    confirmed_by: str | None
    trace_id: str
    data_sha256: HexDigest
    events_sha256: HexDigest
    report_url: str
    reviews_url: str


class ExportOutput(Model):
    download_url: str
    report_url: str
    reviews_url: str
    link_ttl_seconds: int


JobResult = IngestResult | ProfileResult | PlanResult | CleanResult | ExportOutput
Result = TypeVar("Result")


class JobOutput(Model, Generic[Result]):
    job_id: UUID
    status: Literal["queued", "running", "cancel_requested", "succeeded", "rejected", "failed", "cancelled"]
    stage: str
    operation: Literal["ingest", "profile", "plan", "clean", "export"]
    updated_at: float
    attempt: int
    trace_id: str
    result_version_id: str | None
    result: Result | None
    error: ErrorOutput | None


class QualityOutput(Model):
    ruleset_version: str
    passed: bool
    blocking: dict[str, int]
    reviews: int
    rows: int
    report_url: str
    reviews_url: str


TOOLS = {
    "begin_upload": (BeginUpload, UploadOutput, "申请 CSV 或 XLSX 文件的短时上传入口。"),
    "finish_upload": (FinishUpload, JobOutput[IngestResult], "登记上传校验作业。XLSX 含多个工作表时指定 sheet。"),
    "profile_data": (Profile, JobOutput[ProfileResult], "对指定数据版本运行脱敏体检。"),
    "plan_cleaning": (Plan, JobOutput[PlanResult], "对指定版本和规则运行全量清洗预览。"),
    "clean_data": (Clean, JobOutput[CleanResult], "提交已预览的清洗计划。影响记录时先在网页确认。"),
    "get_job_status": (Job, JobOutput[JobResult], "查询作业状态及其结果。"),
    "cancel_job": (Job, JobOutput[JobResult], "请求取消尚未结束的作业。"),
    "validate_data": (Validate, QualityOutput, "读取指定质量规则集版本的验收结果。"),
    "export_data": (Export, ExportOutput | JobOutput[ExportOutput], "查询或生成已验收版本的 CSV 下载链接。"),
}
