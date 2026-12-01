# 验收与压测报告

验收日期为 2026-11-25。环境为 Windows Docker Desktop，Linux 虚拟机向 Docker 提供 24 vCPU 和约 7.6 GiB 内存。应用 PostgreSQL 为 17.7，Temporal 为 1.32.2，对象使用私有本地卷。轻 Worker 限制 1.25 vCPU 与 1,600 MiB，重 Worker 限制 2 vCPU 与 2,900 MiB。服务通过本机回环地址访问。

## 功能验收

| 接入方式或用例 | 实测结果 |
| --- | --- |
| MCP TypeScript Client 2.4.0，2026-07-28 | 通过 Bearer 认证、列出 9 个工具，完成样例上传、体检、预览、确认、执行、验收和下载 |
| MCP TypeScript Client 2.4.0，2025-11-25 | 同一路径完成相同流程，导出字节与新版协议相同 |
| MCP Inspector CLI 2.13.0 | 独立客户端完成认证、列工具、上传、体检、预览、清洗、验收和下载 |
| Microsoft Edge | 页面成功登录、上传、显示结果版本，390 px 视口无需横向滚动 |
| 订单正确性 | 6 行输入、4 行输出、2 行删除、3 项复核，前导零保留，金额冲突和解析异常可追溯到源行 |
| 验收阻断 | 将允许复核数设为 0 后作业返回 `rejected`，报告可查询，CSV 导出被拒绝 |
| 幂等与隔离 | 10 次并发重复提交返回同一作业 ID。相同幂等键改用其他计划返回冲突。另一项目无法读取数据集、作业、计划和产物，也无法代为确认 |
| 租约与发布 | 已在自动化测试中覆盖取消与发布互斥、旧租约失效、对象写入后发布失败的恢复路径 |
| Worker 强制中断 | 100 MiB CSV 正在清洗时停止并重启重 Worker。作业在第 2 次尝试成功，耗时 40.80 s，结果影响摘要一致，PostgreSQL 仅登记一个结果版本 |
| PostgreSQL RLS | 数据集版本、上传、计划和作业表均开启且强制使用 RLS |
| Prometheus | API 与队列两个抓取目标均为 `up` |
| 备份恢复 | 将业务库与对象数据恢复至隔离副本。备份 24.38 s，恢复和校验 17.62 s。验证 80 个版本引用的 233 个对象，未发现摘要或引用错误 |

## 并发与文件规模

10 个客户端连接使用同一开发 Agent 身份，跑三轮短查询和独立清洗提交，各取得 30 个样本。采样与等待使用本机时间，项目验收阈值分别为 1 s 和 2 s。观察到短查询 P95 为 **126 ms**，清洗提交 P95 为 **166 ms**。

| 文件 | 大小和输入行数 | 上传 | 导入完成 | 全量预览 | 清洗完成 | 出入核对 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| CSV | 104,857,600 B / 133,747 行 | 2.35 s | 6.99 s | 13.98 s | 9.20 s | 排序去重后 66,874 行，删除 66,873 行 |
| XLSX | 20,761,690 B / 44,659 行 | 0.24 s | 4.58 s | 6.88 s | 4.59 s | 指定 Orders 工作表，保留 44,659 行 |

两组文件均在首次执行通过质量验收。导入、预览和清洗从作业提交后计时，包含排队与约 1.1 s 的轮询精度。CSV 清洗首次观察到运行约为 2.32 s，XLSX 约为 1.16 s。容器 cgroup 记录的重 Worker 和轻 Worker 内存峰值约为 715 MiB 和 424 MiB，低于各自配额。上述时延适用于本机条件。

## 复现

~~~sh
python -m unittest discover -s tests -v
python -m dataclean.schema_export --check
npm ci
npm run build
python scripts/dev.py init
docker compose up -d --build
python scripts/acceptance.py mcp
python scripts/acceptance.py inspector
python scripts/benchmark_inputs.py .data/bench-inputs
python scripts/acceptance.py benchmark --large .data/bench-inputs --report .data/benchmark.json
~~~

并发复测时可在隔离验收环境临时提高 `REQUESTS_PER_MINUTE`，避免多连接使用同一身份时被每分钟配额合并限制。设置 `DATACLEAN_TEST_RESTART_WORKER=1` 后重跑大文件压测，会在 CSV 清洗期间强制停止并重启当前 Compose 项目的重 Worker。此选项仅用于独立验收环境。两种部署方式及备份说明见 [部署与排障](OPERATIONS.md)。

OAuth 测试覆盖签名、受众和作用域。S3 测试覆盖源对象版本和 ETag 条件读取。共享环境的验收还需接入实际 OAuth 提供方、正式域名与私有 S3，并在目标资源配额下复测远程时延。恢复演练覆盖业务库和对象，生产环境的 Temporal 恢复时间及数据丢失窗口需由实际部署演练测定。
