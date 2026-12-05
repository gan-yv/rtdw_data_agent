"""M1 验收：消费 Kafka topic 并统计事件数 / 事件类型分布。"""

import argparse
import json
import time

from confluent_kafka import Consumer, KafkaError


def main() -> None:
    parser = argparse.ArgumentParser(description="消费并统计 Kafka 事件")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="ecommerce_events")
    parser.add_argument("--expected", type=int, default=None)
    parser.add_argument("--timeout", type=float, default=15.0)
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": "m1-verify",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([args.topic])

    counts: dict[str, int] = {}
    total = 0
    deadline = time.time() + args.timeout
    try:
        while time.time() < deadline:
            if args.expected and total >= args.expected:
                break
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())
            event = json.loads(msg.value().decode("utf-8"))
            counts[event["event_type"]] = counts.get(event["event_type"], 0) + 1
            total += 1
    finally:
        consumer.close()

    print(f"consumed={total} counts={counts}")


if __name__ == "__main__":
    main()
