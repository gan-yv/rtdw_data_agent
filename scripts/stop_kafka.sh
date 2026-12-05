#!/usr/bin/env bash
PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
export JAVA_HOME="$PROJECT_DIR/runtime/jdk17"
export PATH="$JAVA_HOME/bin:$PATH"
"$PROJECT_DIR/runtime/kafka/bin/kafka-server-stop.sh"
