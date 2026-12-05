"""M1 生产者：把 events.jsonl 逐行写入 Kafka topic。"""

import argparse

from confluent_kafka import Producer


def main() -> None:
    parser = argparse.ArgumentParser(description="写入事件到 Kafka")
    parser.add_argument("--input", default="data/events/events.jsonl")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="ecommerce_events")
    parser.add_argument("--batch", type=int, default=2000)
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    delivered = [0]

    def on_delivery(err, msg):
        if err is None:
            delivered[0] += 1

    count = 0
    with open(args.input, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            producer.produce(
                args.topic,
                value=line.encode("utf-8"),
                callback=on_delivery,
            )
            count += 1
            if count % args.batch == 0:
                producer.poll(0)

    producer.flush()
    print(f"produced={count} delivered={delivered[0]}")


if __name__ == "__main__":
    main()
