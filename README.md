# DataClean MCP

面向多用户的表格清洗服务，支持 CSV 和单张 XLSX 工作表。Agent 通过 Streamable HTTP 提交体检、预览、清洗和导出作业。用户在网页上传文件、确认影响记录的计划、查询进度并下载产物。

## 启动

需要 Docker 和 Compose。在项目目录运行以下命令。

~~~sh
python scripts/dev.py init
docker compose up -d --build
python scripts/dev.py credentials
~~~

用命令显示的 demo-reviewer 网页凭证登录 [数据清洗工作台](http://127.0.0.1:8080/)。MCP 地址为 [http://127.0.0.1:8080/mcp](http://127.0.0.1:8080/mcp)，在 Authorization 请求头中使用 Bearer 认证，凭证为 demo-agent 的 MCP 凭证。other-agent 和 other-reviewer 属于另一个项目，可用于验证数据隔离。

也可以直接在 Python 3.13 与 Node.js 22+ 环境运行。该模式使用 SQLite、私有本地目录与独立轮询 Worker。

~~~sh
python -m pip install -r requirements.txt
npm ci
npm run build
python scripts/dev.py init
python scripts/dev.py run
~~~

## 跑一次订单流程

1. 在网页上传 [orders.csv](examples/orders.csv)，等待校验作业返回数据集及版本 ID。
2. Agent 用这组 ID 调用 `profile_data`，通过 `get_job_status` 获取脱敏体检。体检会识别前导零和有日月歧义的日期。
3. 将 [order-rules.json](examples/order-rules.json) 中的规则和质量门槛连同版本 ID 传给 `plan_cleaning`。预览会返回计划 ID、规则摘要和复核页，预计保留 4 行，删除 2 行，产生 3 项复核记录。
4. 在浏览器打开复核页并确认。Agent 提交 `clean_data` 并提供幂等键，重发相同请求时沿用此键。
5. 作业成功后，用结果版本调用 `validate_data` 和 `export_data`。打开下载页并登录后可领取临时下载链接。将样例 `max_reviews` 改为 `0` 可以观察验收阻断，同时仍可查看质量报告和复核记录。

## 交付文件

| 文件 | 内容 |
| --- | --- |
| [客户端接入](docs/CLIENTS.md) | 认证、工具契约、接入示例 |
| [部署和排障](docs/OPERATIONS.md) | 共享部署、监控、数据库与文件恢复 |
| [验收和压测](docs/ACCEPTANCE.md) | 实测环境、结果、复现命令 |
| [MCP JSON Schema](contracts/mcp-tools.json) | 九个工具的输入、输出和业务错误 |
| [项目计划书](计划书.md) | 范围、技术选型和验收目标 |

引擎也可单独运行，生成 Parquet、质量报告、复核与源行记录，以及验收通过时的 CSV。输出路径应为新目录。

~~~sh
python -m dataclean.cli examples/orders.csv examples/order-rules.json sample-output
python -m unittest discover -s tests -v
python -m dataclean.schema_export --check
npm run test:mcp
~~~

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
