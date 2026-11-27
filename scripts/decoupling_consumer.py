"""Consume Kafka into an idempotent SQLite sink for Soal 1c."""

from __future__ import annotations

import argparse
import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition

from common import BROKER, TOPIC
from reporting import print_rows, print_section, utc_now


def initialise_database(connection: sqlite3.Connection) -> None:
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS received (
            wiki TEXT NOT NULL,
            id TEXT NOT NULL,
            payload TEXT NOT NULL,
            PRIMARY KEY (wiki, id)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS processed_offsets (
            partition_id INTEGER NOT NULL,
            kafka_offset INTEGER NOT NULL,
            wiki TEXT NOT NULL,
            id TEXT NOT NULL,
            PRIMARY KEY (partition_id, kafka_offset)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS consumer_runs (
            run_id TEXT PRIMARY KEY,
            group_id TEXT NOT NULL,
            db_path TEXT NOT NULL,
            started_at TEXT NOT NULL,
            stopped_at TEXT,
            status TEXT NOT NULL,
            events_seen INTEGER NOT NULL DEFAULT 0,
            unique_inserted INTEGER NOT NULL DEFAULT 0,
            duplicates INTEGER NOT NULL DEFAULT 0,
            error TEXT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS consumer_commits (
            run_id TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            next_offset INTEGER NOT NULL,
            PRIMARY KEY (run_id, partition_id, next_offset)
        )
        """
    )
    connection.commit()


def decode_event(message: Any) -> tuple[str, str, str]:
    """Validate one normalized Kafka payload before writing it."""
    payload = message.value().decode("utf-8")
    event = json.loads(payload)
    if not isinstance(event, dict) or event.get("wiki") is None or event.get("id") is None:
        raise ValueError("Kafka payload tidak memiliki wiki dan id")
    return str(event["wiki"]), str(event["id"]), payload


def start_run(connection: sqlite3.Connection, run_id: str, group_id: str, db_path: str) -> str:
    started_at = utc_now()
    connection.execute(
        """
        INSERT INTO consumer_runs(run_id, group_id, db_path, started_at, status)
        VALUES (?, ?, ?, ?, ?)
        """,
        (run_id, group_id, db_path, started_at, "running"),
    )
    connection.commit()
    return started_at


def finish_run(
    connection: sqlite3.Connection,
    run_id: str,
    status: str,
    events_seen: int,
    unique_inserted: int,
    duplicates: int,
    error: str | None,
) -> None:
    connection.execute(
        """
        UPDATE consumer_runs
        SET stopped_at=?, status=?, events_seen=?, unique_inserted=?, duplicates=?, error=?
        WHERE run_id=?
        """,
        (utc_now(), status, events_seen, unique_inserted, duplicates, error, run_id),
    )
    connection.commit()


def record_commits(
    connection: sqlite3.Connection,
    run_id: str,
    offsets: dict[int, int],
) -> None:
    recorded_at = utc_now()
    connection.executemany(
        """
        INSERT OR IGNORE INTO consumer_commits(run_id, recorded_at, partition_id, next_offset)
        VALUES (?, ?, ?, ?)
        """,
        [(run_id, recorded_at, partition, offset) for partition, offset in offsets.items()],
    )
    connection.commit()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Kafka consumer dengan sink SQLite idempoten")
    parser.add_argument("--db", default="results/decoupling.sqlite")
    parser.add_argument("--group", default="wiki-monitor-decoupling")
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--topic", default=TOPIC)
    return parser


def run(args: argparse.Namespace) -> None:
    database_path = Path(args.db)
    database_path.parent.mkdir(parents=True, exist_ok=True)
    database = sqlite3.connect(database_path)
    initialise_database(database)
    run_id = uuid.uuid4().hex[:12]
    start_run(database, run_id, args.group, str(database_path))

    consumer = Consumer(
        {
            "bootstrap.servers": args.broker,
            "group.id": args.group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([args.topic])
    events_seen = 0
    unique_inserted = 0
    duplicates = 0
    status = "stopped_by_user"
    error_message: str | None = None

    print_section("SOAL 1C", "Consumer Kafka dengan sink SQLite")
    print_rows(
        [
            ("Run ID", run_id),
            ("Consumer group", args.group),
            ("Topic", args.topic),
            ("Database", database_path),
            ("Aturan commit", "SQLite commit selesai sebelum Kafka offset commit"),
            ("Cara menghentikan", "Ctrl+C; biarkan producer tetap berjalan sekitar 120 detik"),
        ]
    )

    try:
        while True:
            batch = consumer.consume(num_messages=500, timeout=2)
            if not batch:
                continue

            next_offsets: dict[int, int] = {}
            with database:
                for message in batch:
                    if message.error():
                        raise RuntimeError(str(message.error()))
                    wiki, event_id, payload = decode_event(message)
                    inserted = database.execute(
                        "INSERT OR IGNORE INTO received(wiki, id, payload) VALUES (?, ?, ?)",
                        (wiki, event_id, payload),
                    ).rowcount == 1
                    database.execute(
                        """
                        INSERT OR IGNORE INTO processed_offsets(
                            partition_id, kafka_offset, wiki, id
                        ) VALUES (?, ?, ?, ?)
                        """,
                        (message.partition(), message.offset(), wiki, event_id),
                    )
                    events_seen += 1
                    unique_inserted += int(inserted)
                    duplicates += int(not inserted)
                    next_offsets[message.partition()] = max(
                        next_offsets.get(message.partition(), -1), message.offset() + 1
                    )

            consumer.commit(
                offsets=[
                    TopicPartition(args.topic, partition, offset)
                    for partition, offset in next_offsets.items()
                ],
                asynchronous=False,
            )
            record_commits(database, run_id, next_offsets)
            total_unique = database.execute(
                "SELECT COUNT(*) FROM received"
            ).fetchone()[0]
            print(
                f"run={run_id} events_seen={events_seen} "
                f"unique_inserted={unique_inserted} duplicates={duplicates} "
                f"total_unique={total_unique}",
                flush=True,
            )
    except KeyboardInterrupt:
        print("Consumer dihentikan pengguna.", flush=True)
    except Exception as exc:
        status = "failed"
        error_message = str(exc)
        raise
    finally:
        finish_run(
            database,
            run_id,
            status,
            events_seen,
            unique_inserted,
            duplicates,
            error_message,
        )
        consumer.close()
        database.close()


def main() -> None:
    run(build_parser().parse_args())


if __name__ == "__main__":
    main()
