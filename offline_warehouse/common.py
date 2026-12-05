"""M2 离线数仓公共模块。

集中定义项目路径、事件 / 渠道口径和 SparkSession 工厂，
保证构建脚本与对账脚本使用同一套口径，避免硬编码散落各处。
"""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

# 项目根目录：本文件位于 <root>/offline_warehouse/common.py，
# 向上两级即为项目根目录。
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 数据与数仓各层输出路径
RAW_EVENTS = PROJECT_ROOT / "data" / "events" / "events.jsonl"
WAREHOUSE = PROJECT_ROOT / "data" / "warehouse"
DWD_DIR = WAREHOUSE / "dwd"
DWS_DIR = WAREHOUSE / "dws"
ADS_DIR = WAREHOUSE / "ads"
REPORT_DIR = WAREHOUSE / "report"

# 事件类型（按用户行为漏斗顺序排列）与渠道口径
EVENT_TYPES = ["view", "click", "add_cart", "order", "pay"]
CHANNELS = [
    ("app", "App"),
    ("web", "PC官网"),
    ("h5", "移动H5"),
    ("miniprogram", "小程序"),
]


def get_spark() -> SparkSession:
    """创建本地单机模式的 SparkSession。

    运行前需将 JAVA_HOME 指向项目内的 JDK17（见 scripts/run_offline.sh），
    不依赖系统安装的任何 Java。
    """
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("rtdw_offline_warehouse")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        # 强制驱动与 Worker 使用同一个解释器，避免版本不一致
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)
        # 使用 v2 提交器，减少 Windows 挂载盘上的 rename 操作，提升写入稳定性
        .config(
            "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version",
            "2",
        )
        .getOrCreate()
    )
    # 只保留 ERROR 级日志，避免运行日志刷屏
    spark.sparkContext.setLogLevel("ERROR")
    return spark
