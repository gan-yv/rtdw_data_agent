"""M5 数据准备：把离线指标报告导入 SQLite，作为 NL2SQL 的只读查询库。

设计说明：
- 用 SQLite 作为查询后端，天然支持「只读打开 + 库内只有白名单表」；
- 任何不在库中的表被 SQL 引用时，SQLite 会直接报 no such table，
  等价于白名单校验。
"""

import json
import sqlite3
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OFFLINE_REPORT = PROJECT_ROOT / "data" / "warehouse" / "report" / "ads_metrics.json"
DB_FILE = PROJECT_ROOT / "data" / "warehouse" / "agent.db"


def build(conn: sqlite3.Connection, report: dict) -> None:
    """根据离线指标报告建表并写入数据。"""
    conn.executescript(
        """
        DROP TABLE IF EXISTS ads_trade_daily;
        DROP TABLE IF EXISTS dws_trade_channel_daily;
        DROP TABLE IF EXISTS funnel;
        DROP TABLE IF EXISTS retention_d1;
        DROP TABLE IF EXISTS repurchase;

        CREATE TABLE ads_trade_daily (
          event_date TEXT PRIMARY KEY,
          uv INTEGER, pv INTEGER, view_count INTEGER, click_count INTEGER,
          add_cart_count INTEGER, order_count INTEGER, pay_count INTEGER,
          order_amount REAL, gmv REAL,
          order_conversion REAL, pay_conversion REAL
        );
        CREATE TABLE dws_trade_channel_daily (
          event_date TEXT, channel TEXT,
          view_count INTEGER, uv INTEGER, order_count INTEGER, pay_count INTEGER,
          gmv REAL,
          PRIMARY KEY (event_date, channel)
        );
        CREATE TABLE funnel (
          stage TEXT PRIMARY KEY, cnt INTEGER
        );
        CREATE TABLE retention_d1 (
          event_date TEXT PRIMARY KEY, uv INTEGER, next_day_uv INTEGER,
          retention_rate REAL
        );
        CREATE TABLE repurchase (
          paying_users INTEGER, repurchase_users INTEGER, repurchase_rate REAL
        );
        """
    )

    # 每日指标
    conn.executemany(
        """
        INSERT INTO ads_trade_daily VALUES (
          :event_date, :uv, :pv, :view_count, :click_count, :add_cart_count,
          :order_count, :pay_count, :order_amount, :gmv,
          :order_conversion, :pay_conversion
        )
        """,
        report["daily"],
    )

    # 渠道日指标
    conn.executemany(
        """
        INSERT INTO dws_trade_channel_daily VALUES (
          :event_date, :channel, :view_count, :uv, :order_count, :pay_count, :gmv
        )
        """,
        report["channel_daily"],
    )

    # 漏斗
    funnel = report["funnel"]
    stage_map = [
        ("view", "view_count"),
        ("click", "click_count"),
        ("add_cart", "add_cart_count"),
        ("order", "order_count"),
        ("pay", "pay_count"),
    ]
    conn.executemany(
        "INSERT INTO funnel VALUES (?, ?)",
        [(stage, funnel[key]) for stage, key in stage_map],
    )

    # 留存
    conn.executemany(
        "INSERT INTO retention_d1 VALUES (:event_date, :uv, :next_day_uv, :retention_rate)",
        report["retention_d1"],
    )

    # 复购
    repurchase = report["repurchase"]
    conn.execute(
        "INSERT INTO repurchase VALUES (?, ?, ?)",
        (
            repurchase["paying_users"],
            repurchase["repurchase_users"],
            repurchase["repurchase_rate"],
        ),
    )


def main() -> None:
    report = json.loads(OFFLINE_REPORT.read_text(encoding="utf-8"))
    conn = sqlite3.connect(DB_FILE)
    try:
        build(conn, report)
        conn.commit()
    finally:
        conn.close()
    print(f"agent.db built: {DB_FILE}")


if __name__ == "__main__":
    main()
