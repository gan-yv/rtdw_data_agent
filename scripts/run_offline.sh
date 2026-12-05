#!/usr/bin/env bash
# M2 一键运行：设置 JAVA_HOME 后构建离线数仓并对账
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
export JAVA_HOME="$PROJECT_DIR/runtime/jdk17"
export PATH="$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"

cd "$PROJECT_DIR"
.venv/bin/python offline_warehouse/build_warehouse.py
.venv/bin/python offline_warehouse/reconcile.py
