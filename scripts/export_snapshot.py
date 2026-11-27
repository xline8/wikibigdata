"""Export a fixed Kafka watermark range for the RDD and SQL experiments."""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from common import BROKER, TOPIC
from reporting import print_rows, print_section, utc_now, write_json


def export_snapshot(
    output: str,
    max_records: int,
    topic: str = TOPIC,
    broker: str = BROKER,
) -> dict[str, Any]:
    """Export records between current low and high watermarks."""
    if max_records < 0:
        raise ValueError("--max-records tidak boleh negatif")

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": "snapshot-exporter",
            "enable.auto.commit": False,
            "enable.partition.eof": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic=topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Kafka topic unavailable: {topic_metadata}")

        starts: list[TopicPartition] = []
        boundaries: dict[int, int] = {}
        lows: dict[int, int] = {}
        for partition in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), cached=False
            )
            lows[partition] = low
            boundaries[partition] = high
            starts.append(TopicPartition(topic, partition, low))

        available = sum(boundaries[p] - lows[p] for p in boundaries)
        target = min(max_records, available) if max_records else available
        counts: Counter[int] = Counter()
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        consumer.assign(starts)
        exported = 0
        with output_path.open("w", encoding="utf-8") as handle:
            while exported < target:
                message = consumer.poll(15)
                if message is None:
                    raise TimeoutError(
                        f"Kafka snapshot timeout pada {exported}/{target}; "
                        "periksa koneksi broker"
                    )
                if message.error():
                    raise RuntimeError(str(message.error()))
                if message.offset() >= boundaries[message.partition()]:
                    continue
                handle.write(message.value().decode("utf-8", errors="replace"))
                handle.write("\n")
                counts[message.partition()] += 1
                exported += 1
                if exported % 25_000 == 0:
                    print(f"exported={exported}", flush=True)
    finally:
        consumer.close()

    return {
        "created_at_utc": utc_now(),
        "topic": topic,
        "broker": broker,
        "output": output,
        "requested_max_records": max_records,
        "available_records_at_start": available,
        "records_exported": exported,
        "partition_counts": {str(key): value for key, value in sorted(counts.items())},
        "watermarks": {
            str(partition): {"earliest": lows[partition], "next_offset": boundaries[partition]}
            for partition in sorted(boundaries)
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Export a Kafka snapshot as JSONL")
    parser.add_argument("--output", default="results/snapshot.jsonl")
    parser.add_argument("--manifest")
    parser.add_argument("--max-records", type=int, default=200_000)
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()

    report = export_snapshot(
        output=args.output,
        max_records=args.max_records,
        topic=args.topic,
        broker=args.broker,
    )
    manifest = args.manifest or f"{args.output}.manifest.json"
    write_json(manifest, report)
    print_section("SOAL 2A / 3A", "Ekspor snapshot Kafka ke JSONL")
    print_rows(
        [
            ("Topic", report["topic"]),
            ("Records tersedia saat mulai", report["available_records_at_start"]),
            ("Records diekspor", report["records_exported"]),
            ("Output", report["output"]),
            ("Manifest", manifest),
        ]
    )
    for partition, count in report["partition_counts"].items():
        print(f"partition={partition} exported={count}")


if __name__ == "__main__":
    main()
