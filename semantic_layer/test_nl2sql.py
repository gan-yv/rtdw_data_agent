"""M5 验收：22 道 NL2SQL 测试题，统计生成 SQL 的执行准确率并记录失败案例。"""

import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from semantic_layer import nl2sql  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_FILE = PROJECT_ROOT / "data" / "warehouse" / "agent.db"
FAILURE_FILE = PROJECT_ROOT / "data" / "warehouse" / "report" / "nl2sql_failures.json"

# 测试用例：(问题, 黄金 SQL)。黄金 SQL 用于计算期望结果，再与生成 SQL 的结果比对
CASES = [
    ("2026-12-01 这一天的 GMV 是多少", "SELECT gmv FROM ads_trade_daily WHERE event_date='2026-12-01'"),
    ("整个期间的 GMV 总和是多少", "SELECT SUM(gmv) FROM ads_trade_daily"),
    ("整个期间一共支付了多少单", "SELECT SUM(pay_count) FROM ads_trade_daily"),
    ("平均每天的 UV 是多少", "SELECT AVG(uv) FROM ads_trade_daily"),
    ("GMV 最高的是哪一天", "SELECT event_date FROM ads_trade_daily ORDER BY gmv DESC LIMIT 1"),
    ("GMV 最低的是哪一天", "SELECT event_date FROM ads_trade_daily ORDER BY gmv ASC LIMIT 1"),
    ("2026-11-29 的支付转化率是多少", "SELECT pay_conversion FROM ads_trade_daily WHERE event_date='2026-11-29'"),
    ("2026-12-03 的 UV 是多少", "SELECT uv FROM ads_trade_daily WHERE event_date='2026-12-03'"),
    ("2026-12-01 的下单数是多少", "SELECT order_count FROM ads_trade_daily WHERE event_date='2026-12-01'"),
    ("2026-12-05 各渠道的 GMV 分别是多少", "SELECT channel, gmv FROM dws_trade_channel_daily WHERE event_date='2026-12-05' ORDER BY gmv DESC"),
    ("2026-12-04 GMV 最高的渠道是哪个", "SELECT channel FROM dws_trade_channel_daily WHERE event_date='2026-12-04' ORDER BY gmv DESC LIMIT 1"),
    ("app 渠道在 2026-11-30 的支付数是多少", "SELECT pay_count FROM dws_trade_channel_daily WHERE event_date='2026-11-30' AND channel='app'"),
    ("整体浏览数是多少", "SELECT cnt FROM funnel WHERE stage='view'"),
    ("整体加购数是多少", "SELECT cnt FROM funnel WHERE stage='add_cart'"),
    ("从下单到支付的转化率是多少", "SELECT (SELECT cnt FROM funnel WHERE stage='pay')*1.0/(SELECT cnt FROM funnel WHERE stage='order')"),
    ("2026-12-02 的次日留存率是多少", "SELECT retention_rate FROM retention_d1 WHERE event_date='2026-12-02'"),
    ("复购用户数是多少", "SELECT repurchase_users FROM repurchase"),
    ("复购率是多少", "SELECT repurchase_rate FROM repurchase"),
    ("2026-12-02 到 2026-12-04 的 GMV 总和", "SELECT SUM(gmv) FROM ads_trade_daily WHERE event_date BETWEEN '2026-12-02' AND '2026-12-04'"),
    ("支付数超过 500 的有几天", "SELECT COUNT(*) FROM ads_trade_daily WHERE pay_count > 500"),
    ("2026-11-29 覆盖了几个渠道", "SELECT COUNT(DISTINCT channel) FROM dws_trade_channel_daily WHERE event_date='2026-11-29'"),
    ("下单数最多的一天是几号", "SELECT event_date FROM ads_trade_daily ORDER BY order_count DESC LIMIT 1"),
]


def normalize(value):
    """统一数值精度：浮点保留 6 位，便于结果比对。"""
    if isinstance(value, float):
        return round(value, 6)
    if isinstance(value, (tuple, list)):
        return tuple(normalize(v) for v in value)
    return value


def run_sql(sql: str) -> list:
    """只读执行 SQL 并返回规范化的结果行。"""
    conn = sqlite3.connect(f"file:{DB_FILE}?mode=ro", uri=True)
    try:
        return [normalize(row) for row in conn.execute(sql).fetchall()]
    finally:
        conn.close()


def main() -> None:
    passed = 0
    failures = []
    for i, (question, gold) in enumerate(CASES, 1):
        try:
            sql, _, rows = nl2sql.ask(question)
            got = sorted([normalize(r) for r in rows])
            expected = sorted(run_sql(gold))
            ok = got == expected
        except Exception as exc:  # noqa: BLE001
            ok = False
            sql = ""
            got = []
            expected = []
            failures.append({"id": i, "question": question, "error": str(exc)})
            print(f"Q{i:02d} ERROR {exc}")
            continue

        if ok:
            passed += 1
            print(f"Q{i:02d} PASS")
        else:
            failures.append(
                {"id": i, "question": question, "gold": gold, "generated": sql,
                 "expected": expected, "got": got}
            )
            print(f"Q{i:02d} FAIL")

    total = len(CASES)
    accuracy = passed / total
    print(f"\n准确率: {passed}/{total} = {accuracy:.1%}")

    FAILURE_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILURE_FILE.write_text(
        json.dumps(
            {"total": total, "passed": passed, "accuracy": accuracy, "failures": failures},
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"失败案例已写入: {FAILURE_FILE}")


if __name__ == "__main__":
    main()
