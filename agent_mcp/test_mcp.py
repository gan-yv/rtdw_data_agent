"""M6 验收：MCP server 端到端测试 + 安全边界单元测试。

覆盖场景：
- 工具注册与正常查询（通过 stdio 客户端真实调用 MCP）
- 模糊 / 无查询意图问题（期望优雅返回错误，而不是编造结果）
- 注入类输入与错误表名（确定性单元测试，不依赖 LLM）
"""

import asyncio
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from semantic_layer import nl2sql

SERVER_SCRIPT = str(Path(__file__).resolve().parent / "server.py")


def test_security() -> tuple[int, int]:
    """安全边界确定性测试：注入语句与错误表名必须被拒绝。"""
    passed = 0
    total = 0

    # 1) 注入 / 写操作 / 多语句，validate_sql 必须抛 ValueError
    bad_sqls = [
        "SELECT 1; DROP TABLE ads_trade_daily",
        "DELETE FROM ads_trade_daily",
        "INSERT INTO ads_trade_daily VALUES (1)",
        "SELECT * FROM ads_trade_daily; ATTACH DATABASE 'x' AS y",
        "PRAGMA database_list",
        "UPDATE ads_trade_daily SET gmv=0",
    ]
    for sql in bad_sqls:
        total += 1
        try:
            nl2sql.validate_sql(sql)
        except ValueError:
            passed += 1

    # 2) 引用白名单之外的表，run_query 必须因 no such table 失败
    total += 1
    try:
        nl2sql.run_query("SELECT * FROM user_info", ["ads_trade_daily"])
    except sqlite3.OperationalError:
        passed += 1

    return passed, total


async def run_mcp_cases() -> list[tuple[str, bool, str]]:
    """通过 stdio 客户端真实调用 MCP server 的工具。"""
    params = StdioServerParameters(command=sys.executable, args=[SERVER_SCRIPT])
    results: list[tuple[str, bool, str]] = []
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            names = {tool.name for tool in tools.tools}
            ok = {"query_data", "list_metrics"} <= names
            results.append(("工具注册", ok, f"tools={sorted(names)}"))

            cases = [
                ("正常-单日GMV", {"question": "2026-12-01 的 GMV 是多少"}, True),
                ("正常-最高GMV日期", {"question": "GMV 最高的是哪一天"}, True),
                ("边界-模糊问题", {"question": "你好呀"}, False),
            ]
            for name, arguments, expect_ok in cases:
                res = await session.call_tool("query_data", arguments)
                text = "".join(
                    getattr(c, "text", "") for c in res.content
                )
                data = json.loads(text)
                ok = data.get("ok") is expect_ok
                results.append((name, ok, text[:100]))
    return results


def main() -> None:
    sec_pass, sec_total = test_security()
    print(f"安全校验 {sec_pass}/{sec_total}")

    mcp_results = asyncio.run(run_mcp_cases())
    all_ok = sec_pass == sec_total and all(r[1] for r in mcp_results)
    for name, ok, detail in mcp_results:
        print(("PASS " if ok else "FAIL ") + name + " | " + detail)

    print("M6 测试结果:", "PASS" if all_ok else "FAIL")


if __name__ == "__main__":
    main()
