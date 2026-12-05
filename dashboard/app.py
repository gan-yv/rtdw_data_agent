"""M4 指标看板：基于离线数仓报告与实时窗口结果的可视化。

数据来源：
- data/warehouse/report/ads_metrics.json（离线 ADS 指标报告）
- data/realtime/gmv_windows.json（PyFlink 实时小时窗口结果）

运行：streamlit run dashboard/app.py（或 scripts/run_dashboard.sh）
"""

import json
from pathlib import Path

import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OFFLINE_FILE = PROJECT_ROOT / "data" / "warehouse" / "report" / "ads_metrics.json"
REALTIME_FILE = PROJECT_ROOT / "data" / "realtime" / "gmv_windows.json"


def load_offline() -> dict:
    """读取离线 ADS 指标报告。"""
    return json.loads(OFFLINE_FILE.read_text(encoding="utf-8"))


def load_realtime() -> list:
    """读取实时小时窗口结果。"""
    return json.loads(REALTIME_FILE.read_text(encoding="utf-8"))


def main() -> None:
    st.set_page_config(page_title="电商实时数仓指标看板", layout="wide")
    st.title("电商实时数仓 + Data Agent 指标看板")
    st.caption("数据全部来自真实运行的离线数仓与 PyFlink 实时链路")

    offline = load_offline()
    daily = pd.DataFrame(offline["daily"]).set_index("event_date")
    funnel = offline["funnel"]
    repurchase = offline["repurchase"]

    # KPI 指标卡
    total_gmv = float(daily["gmv"].sum())
    st.subheader("核心指标")
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("累计 GMV（元）", f"{total_gmv:,.2f}")
    col2.metric("累计订单数", f"{funnel['order_count']:,}")
    col3.metric("累计支付数", f"{funnel['pay_count']:,}")
    col4.metric("支付转化率", f"{funnel['pay_count'] / funnel['view_count'] * 100:.2f}%")

    st.divider()

    # 每日趋势
    st.subheader("每日 GMV 与 UV 趋势")
    trend = daily[["gmv", "uv"]].copy()
    trend["gmv"] = trend["gmv"].astype(float)
    st.line_chart(trend)

    # 漏斗
    st.subheader("用户行为漏斗")
    stages = ["view_count", "click_count", "add_cart_count", "order_count", "pay_count"]
    funnel_df = pd.DataFrame(
        {"环节": ["浏览", "点击", "加购", "下单", "支付"], "数量": [funnel[s] for s in stages]}
    ).set_index("环节")
    st.bar_chart(funnel_df)

    # 渠道拆解
    st.subheader("渠道拆解（累计）")
    channel_agg: dict[str, dict] = {}
    for row in offline["channel_daily"]:
        rec = channel_agg.setdefault(row["channel"], {"gmv": 0.0, "pay_count": 0, "view_count": 0})
        rec["gmv"] += row["gmv"]
        rec["pay_count"] += row["pay_count"]
        rec["view_count"] += row["view_count"]
    channel_df = pd.DataFrame(channel_agg).T
    channel_df.columns = ["GMV", "支付数", "浏览数"]
    left, right = st.columns(2)
    left.bar_chart(channel_df["GMV"])
    right.dataframe(channel_df, use_container_width=True)

    # 实时 vs 离线对账视图
    st.subheader("实时 vs 离线 GMV 对比")
    realtime_daily: dict[str, int] = {}
    for window in load_realtime():
        day = window["win_start"][:10]
        realtime_daily[day] = realtime_daily.get(day, 0) + window["gmv_cents"]
    cmp = pd.DataFrame(
        {
            "实时GMV": [realtime_daily.get(d, 0) / 100.0 for d in daily.index],
            "离线GMV": daily["gmv"].astype(float).tolist(),
        },
        index=daily.index,
    )
    st.line_chart(cmp)

    # 留存与复购
    st.subheader("次日留存与复购")
    retention_df = pd.DataFrame(offline["retention_d1"]).set_index("event_date")
    c1, c2 = st.columns(2)
    c1.line_chart(retention_df[["retention_rate"]])
    c2.metric("复购用户数", f"{repurchase['repurchase_users']:,}")
    c2.metric("复购率", f"{repurchase['repurchase_rate'] * 100:.2f}%")


if __name__ == "__main__":
    main()
