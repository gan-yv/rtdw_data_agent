#!/usr/bin/env bash
# 项目内隔离环境：所有运行时工具都放在项目 runtime/ 目录下
PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
export JAVA_HOME="$PROJECT_DIR/runtime/jdk17"
export PATH="$JAVA_HOME/bin:$PATH"
export KAFKA_HOME="$PROJECT_DIR/runtime/kafka"
