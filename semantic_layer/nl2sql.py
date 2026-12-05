"""M5 NL2SQL 引擎：自然语言 -> 只读 SQL -> 执行返回结果。

安全设计：
- 只允许 SELECT / WITH 查询，拒绝 INSERT/UPDATE/DELETE/DROP 等写语句；
- 以只读模式打开 SQLite，库中只有白名单表，引用其它表会直接报错；
- 语法/执行失败时最多重试一次，把错误信息反馈给 LLM 修正。
"""

import json
import re
import sqlite3
import sys
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_FILE = PROJECT_ROOT / "data" / "warehouse" / "agent.db"
METRICS_FILE = PROJECT_ROOT / "semantic_layer" / "metrics.json"

FORBIDDEN_WORDS = [
    "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE",
    "ATTACH", "DETACH", "PRAGMA", "REPLACE",
]


def load_metrics() -> dict:
    """读取语义层定义文件。"""
    return json.loads(METRICS_FILE.read_text(encoding="utf-8"))


def get_schema(allowed_tables: list[str]) -> str:
    """从 SQLite 元数据读取白名单表的建表语句，拼成 schema 文本。"""
    conn = sqlite3.connect(f"file:{DB_FILE}?mode=ro", uri=True)
    try:
        rows = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table'"
        ).fetchall()
    finally:
        conn.close()
    ddl = [sql for name, sql in rows if name in allowed_tables and sql]
    return "\n".join(ddl)


def build_messages(question: str, metrics: dict, schema: str) -> list[dict]:
    """构造发给 LLM 的消息：系统提示词（规则+语义层+表结构+示例）+ 用户问题。"""
    table_desc = "\n".join(
        f"- {name}: {info['description']}；字段：{info['columns']}"
        for name, info in metrics["tables"].items()
    )
    metric_desc = "\n".join(
        f"- {info['name']}({','.join(info['aliases'])}): {info['definition']}"
        for info in metrics["metrics"].values()
    )
    system = f"""你是资深数据分析 SQL 专家。请把用户的问题转换成一条 SQLite SQL。

规则：
1. 只输出一条 SQL，不要任何解释、不要 markdown 代码块、不要分号。
2. 只允许 SELECT 或 WITH 开头的只读查询，禁止写操作。
3. 只能查询以下白名单表（库中也只有这些表）。
4. 如果问题与数据查询无关、或无法用白名单表回答，只输出大写 NA，不要编造 SQL。

表结构：
{schema}

表与字段说明：
{table_desc}

指标口径：
{metric_desc}

示例：
问：2026-12-01 的 GMV 是多少
答：SELECT gmv FROM ads_trade_daily WHERE event_date='2026-12-01'
问：GMV 最高的是哪天
答：SELECT event_date FROM ads_trade_daily ORDER BY gmv DESC LIMIT 1
问：整体浏览数
答：SELECT cnt FROM funnel WHERE stage='view'
问：你好呀
答：NA
"""
    return [
        {"role": "system", "content": system},
        {"role": "user", "content": question},
    ]


def chat(messages: list[dict], cfg: dict) -> str:
    """调用 OpenAI 兼容的 /chat/completions 接口（DeepSeek/通义/OpenAI/Ollama 通用）。"""
    url = cfg["base_url"].rstrip("/") + "/chat/completions"
    payload = {
        "model": cfg["model"],
        "messages": messages,
        "temperature": 0,
        "max_tokens": 600,
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {cfg['api_key']}",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return data["choices"][0]["message"]["content"]
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="ignore")[:300]
        raise RuntimeError(f"LLM HTTP {exc.code}: {body}") from exc


def extract_sql(text: str) -> str:
    """从 LLM 输出中提取纯 SQL（去掉代码块与首尾说明文字）。"""
    text = text.strip()
    if "```" in text:
        for part in text.split("```"):
            part = part.strip()
            if part.lower().startswith("sql"):
                part = part[3:].strip()
            if re.match(r"^(SELECT|WITH)\b", part, re.IGNORECASE):
                return part.rstrip(";")
    match = re.search(r"\b(SELECT|WITH)\b", text, re.IGNORECASE)
    if match:
        return text[match.start():].strip().rstrip(";")
    return text.rstrip(";")


def validate_sql(sql: str) -> None:
    """校验 SQL 只读、单语句、不含危险关键字。"""
    upper = sql.upper()
    for word in FORBIDDEN_WORDS:
        if re.search(rf"\b{word}\b", upper):
            raise ValueError(f"包含禁止关键字: {word}")
    if not re.match(r"^\s*(SELECT|WITH)\b", sql, re.IGNORECASE):
        raise ValueError("只允许 SELECT/WITH 查询")
    statements = [s for s in sql.split(";") if s.strip()]
    if len(statements) > 1:
        raise ValueError("只允许一条 SQL")


def run_query(sql: str, allowed_tables: list[str]) -> tuple[list[str], list]:
    """以只读模式执行 SQL，返回列名与结果行。"""
    validate_sql(sql)
    conn = sqlite3.connect(f"file:{DB_FILE}?mode=ro", uri=True)
    try:
        # EXPLAIN QUERY PLAN 既能做语法检查，也能顺带暴露引用了不存在的表
        conn.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        cursor = conn.execute(sql)
        columns = [d[0] for d in cursor.description] if cursor.description else []
        rows = cursor.fetchall()
        return columns, rows
    finally:
        conn.close()


def ask(question: str) -> tuple[str, list[str], list]:
    """完整问答：生成 SQL -> 校验执行 -> 失败重试一次。"""
    metrics = load_metrics()
    allowed_tables = list(metrics["tables"].keys())
    schema = get_schema(allowed_tables)
    cfg = config.get_llm_config()
    messages = build_messages(question, metrics, schema)

    last_text = ""
    for attempt in range(2):
        last_text = chat(messages, cfg)
        sql = extract_sql(last_text)
        if sql.strip().upper() == "NA":
            raise ValueError("无法回答：问题与数据查询无关，请换个具体的指标问题")
        try:
            columns, rows = run_query(sql, allowed_tables)
            return sql, columns, rows
        except Exception as exc:  # noqa: BLE001
            if attempt == 1:
                raise
            messages.append({"role": "assistant", "content": last_text})
            messages.append(
                {"role": "user", "content": f"上面的 SQL 执行报错：{exc}。请修正后只输出一条 SQL。"}
            )
    raise RuntimeError("unreachable")


if __name__ == "__main__":
    question = sys.argv[1] if len(sys.argv) > 1 else "2026-12-01 的 GMV 是多少"
    sql, columns, rows = ask(question)
    print("SQL:", sql)
    print("列:", columns)
    for row in rows:
        print(row)
