#!/usr/bin/env bash
# M5 一键运行：构建 SQLite 查询库 -> 运行 NL2SQL 测试集
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
cd "$PROJECT_DIR"

.venv/bin/python semantic_layer/build_sqlite.py
.venv/bin/python semantic_layer/test_nl2sql.py
