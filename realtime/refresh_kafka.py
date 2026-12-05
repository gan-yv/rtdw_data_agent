"""M3 数据准备：清空并重建 Kafka topic，再把最新事件全量灌入。

离线数仓在 M2 阶段已重新生成多日事件，这里刷新 Kafka 使其与离线数据同源，
保证实时链路与离线链路对账的是同一批数据。
"""

import argparse
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def main() -> None:
    parser = argparse.ArgumentParser(description="重建 Kafka topic 并灌入事件")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="ecommerce_events")
    parser.add_argument("--input", default="data/events/events.jsonl")
    args = parser.parse_args()

    admin = AdminClient({"bootstrap.servers": args.bootstrap})

    # 删除旧 topic（删除是异步的，轮询确认删除完成）
    admin.delete_topics([args.topic])
    while args.topic in admin.list_topics(timeout=5).topics:
        time.sleep(0.5)

    # 重建 topic
    futures = admin.create_topics(
        [NewTopic(args.topic, num_partitions=1, replication_factor=1)]
    )
    for future in futures.values():
        future.result()
    time.sleep(1)

    # 逐行生产事件
    producer = Producer({"bootstrap.servers": args.bootstrap})
    count = 0
    with open(args.input, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            producer.produce(args.topic, value=line.encode("utf-8"))
            count += 1
            if count % 2000 == 0:
                producer.poll(0)
    producer.flush()

    print(f"refreshed topic={args.topic} produced={count}")


if __name__ == "__main__":
    main()
