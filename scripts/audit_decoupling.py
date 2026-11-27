"""Capture Kafka and SQLite state for the Soal 1c recovery experiment."""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from common import BROKER, TOPIC
from reporting import print_rows, print_section, utc_now, write_json


def capture_snapshot(
    db_path: str,
    group: str,
    topic: str = TOPIC,
    broker: str = BROKER,
    phase: str = "audit",
) -> dict[str, Any]:
    """Capture one comparable before/after snapshot without modifying Kafka."""
    database = sqlite3.connect(db_path)
    database.row_factory = sqlite3.Row
    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(topic=topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Kafka topic unavailable: {topic_metadata}")
        partitions = sorted(topic_metadata.partitions)
        committed_rows = consumer.committed(
            [TopicPartition(topic, partition) for partition in partitions],
            timeout=10,
        )
        committed = {
            row.partition: row.offset
            for row in committed_rows
            if row.offset is not None and row.offset >= 0
        }

        partition_rows: dict[str, dict[str, int]] = {}
        missing_total = 0
        backlog_total = 0
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), cached=False
            )
            frontier = max(low, committed.get(partition, low))
            persisted = database.execute(
                """
                SELECT COUNT(*) FROM processed_offsets
                WHERE partition_id=? AND kafka_offset>=? AND kafka_offset<?
                """,
                (partition, low, frontier),
            ).fetchone()[0]
            missing = max(0, frontier - low - persisted)
            backlog = max(0, high - frontier)
            missing_total += missing
            backlog_total += backlog
            partition_rows[str(partition)] = {
                "earliest": low,
                "committed_next_offset": frontier,
                "end_next_offset": high,
                "persisted_offsets": persisted,
                "missing_offsets": missing,
                "backlog": backlog,
            }

        offsets_stored = database.execute(
            "SELECT COUNT(*) FROM processed_offsets"
        ).fetchone()[0]
        unique_events = database.execute(
            "SELECT COUNT(*) FROM received"
        ).fetchone()[0]
        duplicate_source_keys = max(0, offsets_stored - unique_events)
        try:
            runs = [
                dict(row)
                for row in database.execute(
                    """
                    SELECT run_id, group_id, started_at, stopped_at, status,
                           events_seen, unique_inserted, duplicates, error
                    FROM consumer_runs ORDER BY started_at DESC LIMIT 10
                    """
                ).fetchall()
            ]
        except sqlite3.OperationalError:
            runs = []
    finally:
        consumer.close()
        database.close()

    return {
        "question": "Soal 1c",
        "phase": phase,
        "captured_at_utc": utc_now(),
        "topic": topic,
        "broker": broker,
        "group": group,
        "database": str(Path(db_path)),
        "partitions": partition_rows,
        "missing_offsets_before_committed_frontier": missing_total,
        "backlog_not_yet_consumed": backlog_total,
        "processed_offsets": offsets_stored,
        "unique_events": unique_events,
        "duplicate_source_keys": duplicate_source_keys,
        "consumer_runs": runs,
    }


def print_snapshot(snapshot: dict[str, Any]) -> None:
    print_section("SOAL 1C", "Audit pause dan resume consumer")
    print_rows(
        [
            ("Phase", snapshot["phase"]),
            ("Captured UTC", snapshot["captured_at_utc"]),
            ("Consumer group", snapshot["group"]),
            ("Missing offsets", snapshot["missing_offsets_before_committed_frontier"]),
            ("Kafka backlog", snapshot["backlog_not_yet_consumed"]),
            ("Processed offsets", snapshot["processed_offsets"]),
            ("Unique events", snapshot["unique_events"]),
            ("Duplicate source keys", snapshot["duplicate_source_keys"]),
        ]
    )
    print(
        "Partition | Earliest | Committed(next) | End(next) | "
        "Persisted | Missing | Backlog"
    )
    for partition, values in snapshot["partitions"].items():
        print(
            f"{partition:>9} | {values['earliest']:>8} | "
            f"{values['committed_next_offset']:>15} | "
            f"{values['end_next_offset']:>9} | "
            f"{values['persisted_offsets']:>9} | "
            f"{values['missing_offsets']:>7} | {values['backlog']:>7}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit consumer recovery state")
    parser.add_argument("--db", default="results/decoupling.sqlite")
    parser.add_argument("--group", default="wiki-monitor-decoupling")
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument(
        "--phase",
        choices=["before_pause", "after_resume", "audit"],
        default="audit",
    )
    parser.add_argument("--output", default="results/decoupling_audit.json")
    args = parser.parse_args()

    snapshot = capture_snapshot(
        db_path=args.db,
        group=args.group,
        topic=args.topic,
        broker=args.broker,
        phase=args.phase,
    )
    write_json(args.output, snapshot)
    print_snapshot(snapshot)
    print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
