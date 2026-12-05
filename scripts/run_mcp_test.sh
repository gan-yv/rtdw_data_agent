#!/usr/bin/env bash
# M6 一键运行：端到端 MCP 工具测试（含安全边界）
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
cd "$PROJECT_DIR"
.venv/bin/python agent_mcp/test_mcp.py
