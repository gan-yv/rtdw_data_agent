"""M3 对账：Flink 实时小时窗口汇总 vs 离线 DWS 按日指标。

将 Flink 产出的小时窗口按天聚合，与离线数仓报告中的每日
GMV / 下单数 / 支付数逐日比对，验证实时与离线口径一致。
"""

import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
WINDOWS_FILE = PROJECT_ROOT / "data" / "realtime" / "gmv_windows.json"
OFFLINE_FILE = PROJECT_ROOT / "data" / "warehouse" / "report" / "ads_metrics.json"


def main() -> None:
    windows = json.loads(WINDOWS_FILE.read_text(encoding="utf-8"))
    offline = json.loads(OFFLINE_FILE.read_text(encoding="utf-8"))

    # Flink 小时窗口按天聚合
    realtime_daily: dict[str, dict] = {}
    for window in windows:
        day = window["win_start"][:10]
        rec = realtime_daily.setdefault(
            day, {"gmv_cents": 0, "order_count": 0, "pay_count": 0}
        )
        rec["gmv_cents"] += window["gmv_cents"]
        rec["order_count"] += window["order_count"]
        rec["pay_count"] += window["pay_count"]

    # 离线按日指标
    offline_daily = {r["event_date"]: r for r in offline["daily"]}

    ok = True
    print("日期            实时GMV       离线GMV       实时订单 离线订单 实时支付 离线支付 结果")
    for day in sorted(realtime_daily):
        rt = realtime_daily[day]
        of = offline_daily.get(day)
        if of is None:
            print(f"{day}  缺少离线数据")
            ok = False
            continue
        # 离线报告中的 gmv 是「分/100」的浮点值，乘回 100 再四舍五入还原为分
        offline_cents = round(of["gmv"] * 100)
        match = (
            rt["gmv_cents"] == offline_cents
            and rt["order_count"] == of["order_count"]
            and rt["pay_count"] == of["pay_count"]
        )
        if not match:
            ok = False
        print(
            f"{day}  {rt['gmv_cents'] / 100:>12.2f}  {of['gmv']:>12.2f}  "
            f"{rt['order_count']:>8}  {of['order_count']:>8}  "
            f"{rt['pay_count']:>8}  {of['pay_count']:>8}  "
            f"{'OK' if match else 'DIFF'}"
        )

    print("M3 对账结果:", "PASS" if ok else "FAIL")


if __name__ == "__main__":
    main()
