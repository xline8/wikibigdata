"""Capture Kafka watermarks for Soal 1b and Soal 1c evidence."""

from __future__ import annotations

import argparse
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from common import BROKER, TOPIC
from reporting import print_rows, print_section, utc_now, write_json


def capture_offsets(topic: str = TOPIC, broker: str = BROKER) -> dict[str, Any]:
    """Return earliest and next offsets for every partition in a topic."""
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": "offset-inspector",
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic=topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Kafka topic unavailable: {topic_metadata}")

        partitions: dict[str, dict[str, int]] = {}
        for partition in sorted(topic_metadata.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=10,
                cached=False,
            )
            partitions[str(partition)] = {
                "earliest": low,
                "next_offset": high,
                "available_messages": high - low,
            }
    finally:
        consumer.close()

    return {
        "timestamp_utc": utc_now(),
        "topic": topic,
        "broker": broker,
        "partitions": partitions,
        "total_available": sum(
            item["available_messages"] for item in partitions.values()
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Capture Kafka topic offsets")
    parser.add_argument("--output", required=True)
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()

    result = capture_offsets(topic=args.topic, broker=args.broker)
    write_json(args.output, result)
    print_section("SOAL 1B", "Snapshot offset Kafka")
    print_rows(
        [
            ("Topic", result["topic"]),
            ("Waktu UTC", result["timestamp_utc"]),
            ("Jumlah partition", len(result["partitions"])),
            ("Pesan tersedia pada topic", result["total_available"]),
            ("Berkas hasil", args.output),
        ]
    )
    for partition, values in result["partitions"].items():
        print(
            f"partition={partition} earliest={values['earliest']} "
            f"next_offset={values['next_offset']} "
            f"available={values['available_messages']}"
        )


if __name__ == "__main__":
    main()
