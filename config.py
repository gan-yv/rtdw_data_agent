"""项目统一配置模块。

集中管理两件事：
1. 项目本地路径（Windows 宿主机与 WSL 内部两条路径）；
2. LLM 配置（从环境变量或本地 .env 读取，API Key 永不硬编码进代码）。

密钥安全约定：
- API Key 只存在环境变量或项目根目录的 .env 文件中；
- .env 已被 .gitignore 忽略，不会提交到 GitHub。
"""

import os
from pathlib import Path

# ===================== 路径配置 =====================
# 项目根目录（本文件所在目录）
PROJECT_ROOT = Path(__file__).resolve().parent

# WSL 内访问项目根目录的路径（Windows 磁盘 D: 挂载到 /mnt/d）
WSL_PROJECT_ROOT = "/mnt/d/GPTCODEX/CODEX/rtdw_data_agent"

# 运行时工具目录（JDK / Kafka / Flink 连接器 jar）
RUNTIME_DIR = PROJECT_ROOT / "runtime"
JDK17_HOME = RUNTIME_DIR / "jdk17"
KAFKA_HOME = RUNTIME_DIR / "kafka"
FLINK_JAR = RUNTIME_DIR / "flink-jars" / "flink-sql-connector-kafka-3.4.0-1.20.jar"

# 数据与结果目录
DATA_DIR = PROJECT_ROOT / "data"
EVENTS_FILE = DATA_DIR / "events" / "events.jsonl"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
OFFLINE_REPORT = WAREHOUSE_DIR / "report" / "ads_metrics.json"
REALTIME_DIR = DATA_DIR / "realtime"
REALTIME_WINDOWS = REALTIME_DIR / "gmv_windows.json"

# Python 虚拟环境解释器（WSL 内使用）
VENV_PYTHON = PROJECT_ROOT / ".venv" / "bin" / "python"

# ===================== LLM 提供商预设 =====================
LLM_PROVIDERS = {
    "deepseek": {
        "base_url": "https://api.deepseek.com/v1",
        "model": "deepseek-chat",
        "env_keys": ["LLM_API_KEY", "DEEPSEEK_API_KEY"],
    },
    "qwen": {
        "base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "model": "qwen-plus",
        "env_keys": ["LLM_API_KEY", "DASHSCOPE_API_KEY", "QWEN_API_KEY"],
    },
    "openai": {
        "base_url": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "env_keys": ["LLM_API_KEY", "OPENAI_API_KEY"],
    },
    "ollama": {
        "base_url": "http://localhost:11434/v1",
        "model": "qwen2.5:7b",
        "env_keys": [],
    },
}

_ENV_FILE = PROJECT_ROOT / ".env"


def _load_env_file(path: Path) -> None:
    """极简 .env 解析：读取 KEY=VALUE 行，且不覆盖已存在的环境变量。"""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        if key and key not in os.environ:
            os.environ[key] = value


def _first_env(keys: list[str]) -> str:
    """返回第一个非空的同名环境变量值。"""
    for key in keys:
        value = os.environ.get(key)
        if value:
            return value
    return ""


def get_llm_config() -> dict:
    """返回 LLM 配置 dict：provider / base_url / api_key / model。

    读取优先级：环境变量 > 项目根目录 .env > 提供商默认值。
    """
    _load_env_file(_ENV_FILE)

    provider = os.environ.get("LLM_PROVIDER", "").strip().lower() or "deepseek"
    preset = LLM_PROVIDERS.get(provider, LLM_PROVIDERS["deepseek"])

    return {
        "provider": provider,
        "base_url": os.environ.get("LLM_BASE_URL", preset["base_url"]),
        "api_key": _first_env(preset["env_keys"]),
        "model": os.environ.get("LLM_MODEL", preset["model"]),
    }
