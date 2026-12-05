"""M2 离线数仓构建脚本：ODS -> DWD -> DWS -> ADS。

分层说明：
- ODS：原始事件（M1 生成的 JSON Lines），只读取，不落地加工；
- DWD：明细层，拆成 1 张事实表 + 3 张维度表，事实表按 event_date 分区；
- DWS：汇总层，按天、按「天 + 渠道」两张汇总表；
- ADS：应用层，输出指标宽表与指标 JSON 报告（供对账脚本比对）。

金额口径（与对账脚本完全一致）：
- amount = price * quantity（price 为单价，quantity 为数量）；
- 为避免浮点累加误差，先把金额按「分」四舍五入成整数 amount_cents 再求和；
- GMV = 支付事件的 amount_cents 之和；order_amount = 下单事件的 amount_cents 之和。
"""

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import (
    ADS_DIR,
    CHANNELS,
    DWD_DIR,
    DWS_DIR,
    RAW_EVENTS,
    REPORT_DIR,
    get_spark,
)


def load_ods(spark: SparkSession) -> DataFrame:
    """读取 ODS 原始事件，并派生金额相关字段。"""
    df = spark.read.json(str(RAW_EVENTS))

    # 金额（元）：price 统一为单价，金额 = 单价 * 数量
    amount = F.col("price") * F.col("quantity")
    # 金额（分）：floor(x*100 + 0.5) 即四舍五入到分，与对账脚本口径一致
    amount_cents = F.floor(amount * 100 + 0.5).cast("long")

    return df.withColumn("amount", amount).withColumn("amount_cents", amount_cents)


def build_dwd(spark: SparkSession, ods: DataFrame) -> DataFrame:
    """构建 DWD 明细层：事实表 + 用户 / 商品 / 渠道维度表。"""
    # 事实表：保留全部事件明细，按 event_date 分区落地
    fact = ods.select(
        "event_id",
        "event_type",
        "user_id",
        "session_id",
        "product_id",
        "category_id",
        "channel",
        "price",
        "quantity",
        "amount",
        "amount_cents",
        "ts",
        "event_date",
    )
    fact.write.mode("overwrite").partitionBy("event_date").parquet(
        str(DWD_DIR / "dwd_fact_events")
    )

    # 商品维度表：每个商品一行（商品 -> 类目、单价）
    dim_product = ods.select("product_id", "category_id", "price").dropDuplicates(
        ["product_id"]
    )
    dim_product.write.mode("overwrite").parquet(str(DWD_DIR / "dim_product"))

    # 用户维度表：当前仅含用户 ID（生成器未产出更多用户属性）
    dim_user = ods.select("user_id").distinct()
    dim_user.write.mode("overwrite").parquet(str(DWD_DIR / "dim_user"))

    # 渠道维度表：静态渠道字典
    dim_channel = spark.createDataFrame(CHANNELS, schema=["channel", "channel_name"])
    dim_channel.write.mode("overwrite").parquet(str(DWD_DIR / "dim_channel"))

    return fact


def build_dws(fact: DataFrame) -> tuple[DataFrame, DataFrame]:
    """构建 DWS 汇总层：按天、按「天 + 渠道」两张汇总表。"""
    # 按天汇总
    daily = fact.groupBy("event_date").agg(
        F.countDistinct("user_id").alias("uv"),
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias(
            "view_count"
        ),
        F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias(
            "click_count"
        ),
        F.sum(F.when(F.col("event_type") == "add_cart", 1).otherwise(0)).alias(
            "add_cart_count"
        ),
        F.sum(F.when(F.col("event_type") == "order", 1).otherwise(0)).alias(
            "order_count"
        ),
        F.sum(F.when(F.col("event_type") == "pay", 1).otherwise(0)).alias(
            "pay_count"
        ),
        F.sum(
            F.when(F.col("event_type") == "order", F.col("amount_cents")).otherwise(0)
        ).alias("order_amount_cents"),
        F.sum(
            F.when(F.col("event_type") == "pay", F.col("amount_cents")).otherwise(0)
        ).alias("gmv_cents"),
    )
    daily.write.mode("overwrite").parquet(str(DWS_DIR / "dws_trade_daily"))

    # 按天 + 渠道汇总
    channel_daily = fact.groupBy("event_date", "channel").agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias(
            "view_count"
        ),
        F.countDistinct("user_id").alias("uv"),
        F.sum(F.when(F.col("event_type") == "order", 1).otherwise(0)).alias(
            "order_count"
        ),
        F.sum(F.when(F.col("event_type") == "pay", 1).otherwise(0)).alias(
            "pay_count"
        ),
        F.sum(
            F.when(F.col("event_type") == "pay", F.col("amount_cents")).otherwise(0)
        ).alias("gmv_cents"),
    )
    channel_daily.write.mode("overwrite").parquet(
        str(DWS_DIR / "dws_trade_channel_daily")
    )

    return daily, channel_daily


def build_ads(
    fact: DataFrame,
    daily: DataFrame,
    channel_daily: DataFrame,
    source_rows: int,
) -> dict:
    """构建 ADS 应用层：指标宽表 + 漏斗 + 留存 + 复购，并返回指标报告。"""
    # 1) 每日指标宽表（PV 口径 = 浏览事件数）
    ads_daily = daily.select(
        "event_date",
        "uv",
        F.col("view_count").alias("pv"),
        "view_count",
        "click_count",
        "add_cart_count",
        "order_count",
        "pay_count",
        (F.col("order_amount_cents") / 100).alias("order_amount"),
        (F.col("gmv_cents") / 100).alias("gmv"),
        (F.col("order_count") / F.col("view_count")).alias("order_conversion"),
        (F.col("pay_count") / F.col("view_count")).alias("pay_conversion"),
    )
    ads_daily.write.mode("overwrite").parquet(str(ADS_DIR / "ads_trade_daily"))

    # 2) 漏斗：全量事件各环节计数与相邻环节转化率
    funnel_counts = {
        r["event_type"]: r["count"]
        for r in fact.groupBy("event_type").count().collect()
    }
    view = funnel_counts.get("view", 0)
    click = funnel_counts.get("click", 0)
    add_cart = funnel_counts.get("add_cart", 0)
    order = funnel_counts.get("order", 0)
    pay = funnel_counts.get("pay", 0)
    funnel = {
        "view_count": view,
        "click_count": click,
        "add_cart_count": add_cart,
        "order_count": order,
        "pay_count": pay,
        "click_rate": click / view if view else 0.0,
        "add_cart_rate": add_cart / click if click else 0.0,
        "order_rate": order / add_cart if add_cart else 0.0,
        "pay_rate": pay / order if order else 0.0,
    }

    # 3) 次日留存：D 天活跃用户中有多少在 D+1 天再次出现
    users_by_day = fact.select("event_date", "user_id").distinct()
    # 分母：D 天活跃用户数
    uv_by_day = users_by_day.groupBy("event_date").agg(
        F.countDistinct("user_id").alias("uv")
    )
    # 分子：D 天与 D+1 天都活跃的用户数
    next_day_uv = (
        users_by_day.alias("a")
        .join(
            users_by_day.alias("b"),
            (F.col("a.user_id") == F.col("b.user_id"))
            & (
                F.to_date(F.col("b.event_date"))
                == F.date_add(F.to_date(F.col("a.event_date")), 1)
            ),
        )
        .groupBy(F.col("a.event_date").alias("event_date"))
        .agg(F.countDistinct("b.user_id").alias("next_day_uv"))
    )
    retention_df = uv_by_day.join(next_day_uv, "event_date", "inner")
    retention = [
        {
            "event_date": r["event_date"],
            "uv": r["uv"],
            "next_day_uv": r["next_day_uv"],
            "retention_rate": r["next_day_uv"] / r["uv"] if r["uv"] else 0.0,
        }
        for r in retention_df.collect()
    ]

    # 4) 复购：支付次数 >= 2 的用户
    pay_times = fact.filter(F.col("event_type") == "pay").groupBy("user_id").agg(
        F.count("*").alias("pay_times")
    )
    paying_users = pay_times.count()
    repurchase_users = pay_times.filter(F.col("pay_times") >= 2).count()
    repurchase = {
        "paying_users": paying_users,
        "repurchase_users": repurchase_users,
        "repurchase_rate": repurchase_users / paying_users if paying_users else 0.0,
    }

    # 汇总成 JSON 报告，金额统一以「元」表示，列表按主键排序保证与对账脚本可比
    daily_report = [
        {
            "event_date": r["event_date"],
            "uv": r["uv"],
            "pv": r["pv"],
            "view_count": r["view_count"],
            "click_count": r["click_count"],
            "add_cart_count": r["add_cart_count"],
            "order_count": r["order_count"],
            "pay_count": r["pay_count"],
            "order_amount": r["order_amount"],
            "gmv": r["gmv"],
            "order_conversion": r["order_conversion"],
            "pay_conversion": r["pay_conversion"],
        }
        for r in sorted(
            [row.asDict() for row in ads_daily.collect()],
            key=lambda x: x["event_date"],
        )
    ]
    channel_report = [
        {
            "event_date": r["event_date"],
            "channel": r["channel"],
            "view_count": r["view_count"],
            "uv": r["uv"],
            "order_count": r["order_count"],
            "pay_count": r["pay_count"],
            "gmv": r["gmv_cents"] / 100.0,
        }
        for r in sorted(
            [row.asDict() for row in channel_daily.collect()],
            key=lambda x: (x["event_date"], x["channel"]),
        )
    ]
    report = {
        "source_rows": source_rows,
        "daily": daily_report,
        "channel_daily": channel_report,
        "funnel": funnel,
        "retention_d1": sorted(retention, key=lambda x: x["event_date"]),
        "repurchase": repurchase,
    }

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    report_file = REPORT_DIR / "ads_metrics.json"
    report_file.write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"ADS report written: {report_file}")
    return report


def main() -> None:
    """M2 离线数仓主流程。"""
    spark = get_spark()
    try:
        ods = load_ods(spark)
        fact = build_dwd(spark, ods)
        daily, channel_daily = build_dws(fact)
        source_rows = fact.count()
        build_ads(fact, daily, channel_daily, source_rows)
        print(f"source_rows={source_rows}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
