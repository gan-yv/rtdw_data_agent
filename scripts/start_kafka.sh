#!/usr/bin/env bash
set -e

PROJECT_DIR=/mnt/d/GPTCODEX/CODEX/rtdw_data_agent
export JAVA_HOME="$PROJECT_DIR/runtime/jdk17"
export PATH="$JAVA_HOME/bin:$PATH"
KAFKA_HOME="$PROJECT_DIR/runtime/kafka"
CONFIG="$PROJECT_DIR/kafka/server.properties"
# Kafka 数据目录放 WSL 原生文件系统，避免 Windows 9p 文件系统兼容问题
DATA_DIR=/home/ganyv/rtdw_data_agent_runtime/kafka-data

mkdir -p "$DATA_DIR"

if [ ! -f "$DATA_DIR/.formatted" ]; then
  CID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
  "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CID" -c "$CONFIG" >/dev/null
  touch "$DATA_DIR/.formatted"
  echo "FORMATTED cluster=$CID"
fi

"$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$CONFIG"

for i in $(seq 1 45); do
  if (echo >/dev/tcp/127.0.0.1/9092) 2>/dev/null; then
    echo "KAFKA_UP"
    break
  fi
  sleep 1
done

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic ecommerce_events \
  --partitions 1 --replication-factor 1
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list
