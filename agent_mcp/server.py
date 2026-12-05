"""M6 Data Agent MCP Server：把 NL2SQL Data Agent 封装成 MCP 工具。

对外暴露两个工具：
- list_metrics：列出可查询的表与指标，帮助外部 AI 了解能力边界；
- query_data：自然语言查数，返回 JSON（sql / columns / rows）。

安全约束与 M5 完全一致：只读 + 白名单表 + 语法校验 + 失败重试。
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mcp.server.fastmcp import FastMCP

from semantic_layer import nl2sql

mcp = FastMCP("rtdw-data-agent")


@mcp.tool()
def list_metrics() -> str:
    """列出 Data Agent 可查询的表与指标名称（JSON）。"""
    metrics = nl2sql.load_metrics()
    return json.dumps(
        {
            "tables": list(metrics["tables"].keys()),
            "metrics": {
                key: value["name"] for key, value in metrics["metrics"].items()
            },
        },
        ensure_ascii=False,
    )


@mcp.tool()
def query_data(question: str) -> str:
    """用自然语言查询电商数仓指标，例如「2026-12-01 的 GMV 是多少」。返回 JSON。"""
    try:
        sql, columns, rows = nl2sql.ask(question)
        return json.dumps(
            {
                "ok": True,
                "sql": sql,
                "columns": columns,
                "rows": [list(row) for row in rows],
            },
            ensure_ascii=False,
            default=str,
        )
    except Exception as exc:  # noqa: BLE001
        return json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)


if __name__ == "__main__":
    mcp.run()
