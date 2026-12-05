"""M3 实时链路：Kafka -> PyFlink 事件时间窗口聚合，计算实时 GMV / 订单数。

口径（与离线 DWS 完全一致）：
- 金额按「分」四舍五入（floor(x*100 + 0.5)）后求和，避免浮点累加误差；
- GMV = 支付事件金额之和；order_count = 下单事件数；pay_count = 支付事件数；
- 使用 1 小时滚动事件时间窗口，时间基准设为 Asia/Shanghai；
- Kafka 源用「最早 offset 读到最新 offset」的有界模式，便于本地一次性跑完并收集结果。
"""

import json
from pathlib import Path

from pyflink.table import EnvironmentSettings, TableEnvironment

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUT_FILE = PROJECT_ROOT / "data" / "realtime" / "gmv_windows.json"
JAR = (
    PROJECT_ROOT
    / "runtime"
    / "flink-jars"
    / "flink-sql-connector-kafka-3.4.0-1.20.jar"
)


def main() -> None:
    # 流式执行环境
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    # 统一时间基准为中国时区，保证窗口日期与离线 event_date 一致
    t_env.get_config().set_local_timezone("Asia/Shanghai")
    # 加载 Kafka SQL 连接器
    t_env.get_config().get_configuration().set_string(
        "pipeline.jars", f"file://{JAR}"
    )

    # Kafka 源表：事件时间列 + 水位线（允许 1 分钟乱序）
    t_env.execute_sql(
        """
        CREATE TABLE kafka_events (
          event_id STRING,
          event_type STRING,
          user_id STRING,
          session_id STRING,
          product_id STRING,
          category_id STRING,
          channel STRING,
          price DOUBLE,
          quantity INT,
          ts BIGINT,
          event_date STRING,
          ts_ltz AS TO_TIMESTAMP_LTZ(ts, 3),
          WATERMARK FOR ts_ltz AS ts_ltz - INTERVAL '1' MINUTE
        ) WITH (
          'connector' = 'kafka',
          'topic' = 'ecommerce_events',
          'properties.bootstrap.servers' = 'localhost:9092',
          'properties.group.id' = 'flink-m3',
          'scan.startup.mode' = 'earliest-offset',
          'scan.bounded.mode' = 'latest-offset',
          'format' = 'json',
          'json.ignore-parse-errors' = 'true'
        )
        """
    )

    # 过滤掉哨兵等非业务事件
    t_env.execute_sql(
        "CREATE TEMPORARY VIEW clean_events AS "
        "SELECT * FROM kafka_events WHERE event_type <> 'sentinel'"
    )

    # 1 小时滚动窗口聚合：GMV（分）、下单数、支付数
    result = t_env.sql_query(
        """
        SELECT
          DATE_FORMAT(window_start, 'yyyy-MM-dd HH:00') AS win_start,
          SUM(
            CASE WHEN event_type = 'pay'
            THEN CAST(FLOOR(price * quantity * 100 + 0.5) AS BIGINT)
            ELSE 0 END
          ) AS gmv_cents,
          CAST(SUM(CASE WHEN event_type = 'order' THEN 1 ELSE 0 END) AS BIGINT)
            AS order_count,
          CAST(SUM(CASE WHEN event_type = 'pay' THEN 1 ELSE 0 END) AS BIGINT)
            AS pay_count
        FROM TABLE(
          TUMBLE(TABLE clean_events, DESCRIPTOR(ts_ltz), INTERVAL '1' HOUR)
        )
        GROUP BY window_start, window_end
        """
    ).execute()

    # 有界模式下 collect 会在消费完最新 offset 后返回；
    # 字段名从表 schema 获取，与 Row 中的值按位置一一对应
    field_names = result.get_table_schema().get_field_names()
    rows = [dict(zip(field_names, row)) for row in result.collect()]
    rows.sort(key=lambda r: r["win_start"])

    OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    OUT_FILE.write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"FLINK_DONE windows={len(rows)} out={OUT_FILE}")


if __name__ == "__main__":
    main()
