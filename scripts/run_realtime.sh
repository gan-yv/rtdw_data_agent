#!/usr/bin/env bash
# M3 一键运行：确保 Kafka 在线 -> 刷新数据 -> PyFlink 窗口聚合 -> 实时/离线对账
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
export JAVA_HOME="$PROJECT_DIR/runtime/jdk17"
export PATH="$JAVA_HOME/bin:$PATH"

cd "$PROJECT_DIR"

# 若 Kafka 未运行则先启动
if ! (echo >/dev/tcp/127.0.0.1/9092) 2>/dev/null; then
  bash scripts/start_kafka.sh
fi

.venv/bin/python realtime/refresh_kafka.py
mkdir -p data/realtime
.venv/bin/python realtime/flink_gmv_job.py > data/realtime/flink_job.log 2>&1
.venv/bin/python realtime/reconcile_realtime.py
