# 部署与故障排查

## 共享部署

Compose 运行网关、API、发件箱分发器、轻任务 Worker、重任务 Worker、业务 PostgreSQL 和 Temporal PostgreSQL。业务库启动时为应用角色启用强制 RLS。对象默认存放在私有 Docker 卷，可切换到私有 S3。

1. 参照 [.env.example](../.env.example) 配置 `AUTH_MODE=oidc`、实际 HTTPS 域名与密钥。将 [成员配置模板](../config/members.example.json) 复制为 `config/members.json`，使用身份提供方的 `sub` 标识配置成员及复核角色。
2. 在身份提供方注册浏览器 OAuth 客户端，回调为 `PUBLIC_URL + /auth/callback`，启用授权码与 PKCE S256。令牌需声明完整 `/mcp` 资源地址作为 audience，并包含 `dataclean:use`。人工复核还需 `dataclean:review`。配置 issuer、授权、令牌与 JWKS 地址。开发凭证仅用于回环地址。
3. 配置私有 `S3_BUCKET` 与服务角色。建议开启桶版本控制，授予 Worker 对源前缀的 `GetObjectVersion` 权限，并配置就绪检查需要的 `HeadBucket` 权限。对浏览器域名允许 PUT，并允许 `x-amz-checksum-sha256` 请求头。S3 兼容存储可分别设置 `S3_ENDPOINT`、浏览器可达的 `S3_PUBLIC_ENDPOINT` 和 `S3_ADDRESSING_STYLE=path`。临时 `incoming/` 的保留期应覆盖最长作业恢复窗口。
4. 将域名指向主机，运行 `docker compose --profile https up -d --build`。使用自有反向代理时保留 Host、Authorization、MCP 请求头和 SSE 响应流。`/livez` 检查进程存活，`/readyz` 检查业务库及存储。
5. 外置业务库可使用 [表结构](../dataclean/schema.sql) 与 [RLS 脚本](../deploy/postgres/rls.sql)。先建立两个非表所有者角色 `dataclean_app` 和 `dataclean_scheduler`，设定 `NOSUPERUSER NOBYPASSRLS`。配置 `APP_DATABASE_URL` 和 `SCHEDULER_DATABASE_URL`。外部 Temporal 使用 `TEMPORAL_ADDRESS`、`TEMPORAL_NAMESPACE`，可指定 `TEMPORAL_TLS=true` 或 Cloud API key。

对象隔离和配额以 `组织/项目` 为边界。默认每项目最多登记 20 个未完成作业，最多 2 个并行执行。轻任务 Worker 默认 4 槽，重任务 Worker 默认 1 槽。相关参数为 `MAX_QUEUED_PER_TENANT`、`MAX_ACTIVE_PER_TENANT`、`REQUESTS_PER_MINUTE`、`MAX_CSV_BYTES` 和 `MAX_XLSX_BYTES`。DuckDB 内存和外存分别通过 `DUCKDB_MEMORY` 与 `DUCKDB_TEMP_LIMIT` 管理。

## 观测与排查

设置 `GRAFANA_ADMIN_PASSWORD`，运行 `docker compose --profile monitoring up -d` 启用 Prometheus 与 Grafana。Grafana 已配置 Prometheus 数据源。主要指标如下。 [Prometheus 告警](../deploy/monitoring/alerts.yaml)

~~~promql
histogram_quantile(0.95, sum by (le, route) (rate(dataclean_http_request_seconds_bucket[5m])))
dataclean_queue_oldest_seconds
dataclean_outbox_oldest_seconds
dataclean_jobs{status=~"succeeded|rejected|failed"}
dataclean_jobs_retried
dataclean_work_disk_free_bytes
~~~

设置 `OTEL_EXPORTER_OTLP_ENDPOINT` 发送 OTLP HTTP traces。可通过作业的 `trace_id` 关联 API、Temporal 分发和 Worker，通过 `job_id` 筛选执行日志。

| 症状 | 检查及恢复 |
| --- | --- |
| MCP 无法连接或授权反复跳转 | 检查证书、Host、资源元数据、JWT issuer、audience、作用域及项目成员。用 Inspector 检查协议和工具列表 |
| 上传后拿不到数据版本 | 核对导入校验阶段、文件实际字节、SHA-256、编码、分隔符或工作表。凭证过期时重新申请 |
| 长时间排队 | 查看发件箱等待时长、Temporal 连接、Worker 任务队列和项目配额 |
| 清洗中断或失败 | 用 `job_id` 和 `attempt` 查询阶段及重试。检查临时盘、内存、对象存储和工作流历史 |
| 重复请求 | 对相同计划沿用原键。计划变化后使用新键 |
| 下载过期或文件缺失 | 在登录下载页重签。已发布结果的 CSV 缓存丢失时调用 `export_data` 重新生成 |
| 发布后接入失败 | 暂停放量、对比 Schema 和 SDK 版本、切换到已验收镜像并复测两种协议 |

~~~sh
docker compose ps -a
docker compose logs --tail=200 api gateway dispatcher worker-light worker-heavy
docker compose --profile monitoring run --rm --no-deps queue-metrics python -m dataclean.ops verify
docker compose --profile monitoring run --rm --no-deps queue-metrics python -m dataclean.ops sweep
~~~

`sweep` 默认列出数量。带 `--apply` 时才清理超过保护期、没有活跃作业且无版本引用的临时对象、工作目录和限流记录。已登记的原始、正式结果和报告按版本保留。项目级正式数据到期删除由部署侧安排，执行前核对版本引用。

## 备份与恢复

同时备份业务 PostgreSQL、Temporal PostgreSQL 和对象数据。本机验证可在暂停入口及 Worker 写入后，对业务库运行 `pg_dump -Fc`，并归档 `/var/lib/dataclean/objects`。记录三个组件的备份时间与保留策略。

恢复先使用隔离数据库与新桶或新对象卷。准备运行角色和 RLS 后使用 `pg_restore`，再恢复对象数据。使用 `python -m dataclean.ops verify` 校对业务库中的对象引用与 SHA-256。若包含在途作业，一并恢复 Temporal 历史，核对排队、运行和已发布版本后再开放写入。生产环境恢复时间和数据丢失窗口以其部署演练为准。
