# 客户端接入

## 连接与登录

- 传输为 Streamable HTTP，地址为 `PUBLIC_URL + /mcp`。
- 服务使用官方 TypeScript SDK `@modelcontextprotocol/server` 2.4.0 和 `@modelcontextprotocol/node` 2.1.2。两个协议通过同一路径接入。2026-07-28 使用 `server/discover`，2025-11-25 使用 `initialize` 和 `notifications/initialized`。 [SDK 协议版本](https://ts.sdk.modelcontextprotocol.io/v2/protocol-versions)
- 共享环境通过 `WWW-Authenticate` 指定的 Protected Resource Metadata 发现身份提供方。令牌的 `aud` 必须包含完整 MCP URL，且具备 `dataclean:use`。账号属于多个项目时，可传 `X-Dataclean-Project`，或由签发方在令牌中提供 `dataclean_project`。
- 人工确认经独立浏览器会话完成。确认人需拥有项目 reviewer 角色及 `dataclean:review` 作用域。

可运行 `python scripts/acceptance.py inspector`。手动接入时将占位符换成本地 Agent 凭证。

~~~sh
npx @modelcontextprotocol/inspector --cli http://127.0.0.1:8080/mcp --transport http --method tools/list --header "Authorization: Bearer DEV_AGENT_TOKEN"
~~~

完整 Inspector 验收可以用 `--inspector-js` 指向 Inspector 安装包中 `package.json` 的 `bin.inspector` 文件。

客户端中的附件无法直达远端 MCP 时，先在工作台上传文件，将页面返回的数据集和版本 ID 提供给 Agent。

## 工具契约

| 工具 | 主要参数 | 成功返回 |
| --- | --- | --- |
| `begin_upload` | 文件名、字节数、`csv` 或 `xlsx`、可选 SHA-256 | 上传地址、请求头和到期时间 |
| `finish_upload` | 上传 ID、工作表、CSV 编码和分隔符 | 导入校验作业 |
| `profile_data` | 数据集、版本、可选前 N 行采样大小 | 脱敏体检作业 |
| `plan_cleaning` | 数据集、输入版本、规则数组、质量门槛 | 全量预览作业 |
| `clean_data` | 计划 ID、幂等键 | 清洗及验收作业 |
| `get_job_status` | 作业 ID | 状态、阶段、尝试次数、结果或错误 |
| `cancel_job` | 作业 ID | 取消请求状态或当前终态 |
| `validate_data` | 数据集、结果版本、`ruleset_version` | 本次清洗的验收结果和报告地址 |
| `export_data` | 数据集、已验收版本、格式 `csv` | 导出作业或登录下载页，实际下载凭证默认有效 120 秒 |

拿到 `upload_url` 后用 PUT 发送原始字节，并附上 `upload_headers`。XLSX 含多个工作表时须指定表名。CSV 默认用 UTF-8 BOM 兼容模式及逗号分隔，也可指定 UTF-8、GB18030、分号、制表符和竖线。

作业状态包括 `queued`、`running`、`cancel_requested`、`succeeded`、`rejected`、`failed`、`cancelled`。可每隔 2 秒查询，等待较长时退避。工具执行错误的 `structuredContent` 包含 `code`、`message`、`retryable` 和 `field`，并设置 `isError`。异步执行错误附在作业状态中。协议层另行处理 MCP 消息和参数 Schema 错误。 [完整 JSON Schema](../contracts/mcp-tools.json)

## 清洗及验收规则

- 规则顺序执行。列名区分大小写，`_source_row` 用于溯源。文本处理需放在对应列类型转换前。小数按指定分隔符与精度解析，日期按指定格式解析，失败的值进入复核并在结果中记为空。
- `filter` 的比较值传字符串，服务按列类型解析。空值比较使用 `is_null` 或 `not_null`。`deduplicate` 支持复合键，`keep_first` 和 `keep_last` 使用源行顺序。`review` 保留冲突组，合并纯重复行。空键行保留并进入复核。
- 可使用 `not_null`、`unique`、`regex` 和 `range`，每项可以触发阻断或复核。`unique` 忽略含空值的键。`regex` 和 `range` 跳过空值，`range` 用于转换后的数值和日期。
- 预览提供脱敏摘要。经授权下载的 JSONL 会记录源行、规则、类型转换失败的原值和冲突内容。导出 CSV 对可能被电子表格执行的文本前置单引号。在电子表格应用中，将编号列按文本导入可以保留前导零。

实测范围见 [验收报告](ACCEPTANCE.md)。
