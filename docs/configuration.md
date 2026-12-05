# 项目配置说明

本项目所有配置集中在本文件说明，运行时代码统一从根目录的 `config.py` 读取。

## 一、密钥安全原则

- LLM API Key **不进代码、不进 Git 仓库**。
- 只放在系统环境变量或项目根目录的 `.env` 文件中。
- `.env` 已被 `.gitignore` 忽略，永远不会上传 GitHub。

## 二、配置 LLM

### 方式 1：.env 文件（推荐）

1. 复制 `.env.example` 为 `.env`；
2. 填入提供商与 API Key，例如使用 DeepSeek：

```text
LLM_PROVIDER=deepseek
LLM_BASE_URL=https://api.deepseek.com/v1
LLM_API_KEY=sk-你的密钥
LLM_MODEL=deepseek-chat
```

### 方式 2：系统环境变量

在 Windows 环境变量（或 WSL 的 `~/.bashrc`）中设置同名变量，优先级高于 `.env`。
支持的密钥变量名：`LLM_API_KEY`、`DEEPSEEK_API_KEY`、`DASHSCOPE_API_KEY`、`OPENAI_API_KEY`。

### 支持的提供商

| 提供商 | base_url | 默认模型 | 说明 |
| --- | --- | --- | --- |
| deepseek | https://api.deepseek.com/v1 | deepseek-chat | 便宜，国内直连 |
| qwen | https://dashscope.aliyuncs.com/compatible-mode/v1 | qwen-plus | 便宜，新用户有免费额度 |
| openai | https://api.openai.com/v1 | gpt-4o-mini | 需外币卡 |
| ollama | http://localhost:11434/v1 | qwen2.5:7b | 本机免费，准确率略低 |

## 三、本地路径对照

| 用途 | Windows 路径 | WSL 内路径 |
| --- | --- | --- |
| 项目根目录 | `D:\GPTCODEX\CODEX\rtdw_data_agent` | `/mnt/d/GPTCODEX/CODEX/rtdw_data_agent` |
| Java 17 | `runtime\jdk17` | `runtime/jdk17` |
| Kafka | `runtime\kafka` | `runtime/kafka` |
| Flink Kafka 连接器 | `runtime\flink-jars\flink-sql-connector-kafka-3.4.0-1.20.jar` | 同左 |
| 原始事件 | `data\events\events.jsonl` | `data/events/events.jsonl` |
| 离线指标报告 | `data\warehouse\report\ads_metrics.json` | 同左 |
| 实时窗口结果 | `data\realtime\gmv_windows.json` | 同左 |
| Python 虚拟环境 | `.venv` | `.venv/bin/python` |

## 四、服务端口

- Kafka：`localhost:9092`
- Streamlit 看板：`localhost:8501`
- Ollama（若使用）：`localhost:11434`

## 五、一键脚本

| 脚本 | 作用 |
| --- | --- |
| `scripts/start_kafka.sh` | 启动 Kafka（KRaft） |
| `scripts/stop_kafka.sh` | 停止 Kafka |
| `scripts/run_offline.sh` | 构建离线数仓并对账 |
| `scripts/run_realtime.sh` | 刷新 Kafka + PyFlink 实时聚合 + 对账 |
| `scripts/run_dashboard.sh` | 启动 Streamlit 看板 |

全部脚本在 WSL 中运行：`wsl -d Ubuntu -- bash /mnt/d/GPTCODEX/CODEX/rtdw_data_agent/scripts/<脚本名>`。
