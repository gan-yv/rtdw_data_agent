# 电商实时数仓 + Data Agent 数据问答系统

端到端的电商用户行为实时数仓，并在其上构建一个 Data Agent（NL2SQL 数据问答工具）：用户用自然语言提问（如「昨天 GMV 是多少，按渠道拆」），Agent 解析成 SQL、经校验后执行并返回结果，最终封装成 MCP server / function calling 工具供外部 AI 调用。

## 能力目标

- 数据开发：Flink 实时 + PySpark 离线四层数仓 + 指标口径标准化 + 语义层
- Agent 接入：NL2SQL + 只读白名单校验 + MCP / function calling 封装
- 真实跑通：所有量化数字（数据量、延迟、准确率）来自真实运行日志

## 技术栈

- 数据源：Python 事件生成器（浏览 / 点击 / 加购 / 下单 / 支付）
- 消息队列：Kafka
- 离线链路：PySpark（ODS → DWD → DWS → ADS）
- 实时链路：PyFlink 窗口聚合，结果写 Redis / MySQL
- 看板：Streamlit
- Agent：Python + LLM API，自写函数调用或 LangChain
- 工具封装：MCP server（Python SDK）或 OpenAI function calling

## 总体架构

```text
事件生成器 → Kafka
                ├─→ Flink 实时窗口聚合 → Redis/MySQL（实时指标）
                └─→ 对象存储/数据湖 → PySpark 批 ETL → 数仓分层 → 指标表
                                                              ↓
                                                      语义层（指标口径文件）
                                                              ↓
                                              Data Agent（NL2SQL + 校验 + 兜底）
                                                              ↓
                                                    MCP server / 可被 AI 调用
```

数仓分层：ODS（原始事件）→ DWD（清洗、维度建模）→ DWS（汇总）→ ADS（GMV、UV、转化率、留存、漏斗等指标）。

## 目录结构

```text
rtdw_data_agent/
├── data_generator/     # M1 埋点模拟与数据生成
├── kafka/              # M1 事件写入 Kafka（生产者）
├── offline_warehouse/  # M2 PySpark 离线数仓
├── realtime/           # M3 PyFlink 实时链路
├── dashboard/          # M4 Streamlit 看板
├── semantic_layer/     # M5 语义层 + NL2SQL
├── agent_mcp/          # M6 Agent / MCP 封装
├── scripts/            # 对账、启动、验收脚本
├── docs/               # 架构与设计文档
└── runtime/            # 本地 JDK/Kafka/Flink/Spark（gitignore，不上传）
```

## 里程碑

- M1 埋点模拟与数据生成：事件模型 + N 万条事件写入 Kafka
- M2 离线数仓：PySpark 四层 ETL，指标与手工口径对账
- M3 实时链路：PyFlink 窗口聚合，与离线结果对账
- M4 指标看板：Streamlit KPI / 趋势 / 漏斗 / 筛选
- M5 语义层 + NL2SQL：指标口径文件 + 只读白名单 + 20+ 测试问题
- M6 Agent / MCP 封装：MCP server + 正常 / 异常 / 边界测试

## 运行方式

所有脚本在 WSL 中运行（环境与 LLM 配置详见 `docs/configuration.md`）：

- 启动 / 停止 Kafka：`scripts/start_kafka.sh` / `scripts/stop_kafka.sh`
- 离线数仓（M2）：`scripts/run_offline.sh`
- 实时链路（M3）：`scripts/run_realtime.sh`
- 指标看板（M4）：`scripts/run_dashboard.sh`
- NL2SQL 测试（M5）：`scripts/run_nl2sql.sh`
- MCP 端到端测试（M6）：`scripts/run_mcp_test.sh`

使用 Agent 前，复制 `.env.example` 为 `.env` 并填入 LLM API Key。

## 质量红线

- 先跑通最小闭环，再逐步扩展
- 所有数字来自运行日志，不编造测试结果
- NL2SQL 只读 + 白名单，防止误删 / 注入
- 保留实时 vs 离线对账脚本
