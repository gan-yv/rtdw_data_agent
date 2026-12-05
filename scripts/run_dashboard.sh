#!/usr/bin/env bash
# M4 一键启动 Streamlit 看板（默认监听 8501 端口）
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
cd "$PROJECT_DIR"
.venv/bin/streamlit run dashboard/app.py --server.headless true --server.port 8501
