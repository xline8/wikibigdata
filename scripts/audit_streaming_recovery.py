"""Capture and compare-friendly state for the Soal 4c restart experiment."""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Any

from reporting import print_rows, print_section, utc_now, write_json


def load_batches(progress_path: str) -> list[dict[str, Any]]:
    batches_by_key: dict[tuple[Any, Any], dict[str, Any]] = {}
    path = Path(progress_path)
    if not path.exists():
        return batches
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        if record.get("record_type", "batch") == "batch":
            key = (record.get("run_id"), record.get("batchId"))
            batches_by_key[key] = record
    return list(batches_by_key.values())


def capture(db_path: str, progress_path: str, checkpoint: str, phase: str) -> dict[str, Any]:
    batches = load_batches(progress_path)
    with sqlite3.connect(db_path) as connection:
        row_count, total_edits, bot_edits, max_batch = connection.execute(
            """
            SELECT COUNT(*), COALESCE(SUM(total_edits), 0),
                   COALESCE(SUM(bot_edits), 0), COALESCE(MAX(batch_id), -1)
            FROM wiki_windows
            """
        ).fetchone()
        duplicate_keys = connection.execute(
            """
            SELECT COUNT(*) - COUNT(DISTINCT window_start || '|' || window_end || '|' || wiki)
            FROM wiki_windows
            """
        ).fetchone()[0]
        runs = []
        try:
            connection.row_factory = sqlite3.Row
            runs = [
                dict(item)
                for item in connection.execute(
                    """
                    SELECT run_id, started_at, stopped_at, status,
                           checkpoint, trigger_seconds, source_deduplication, error
                    FROM stream_runs ORDER BY started_at DESC LIMIT 10
                    """
                ).fetchall()
            ]
        except sqlite3.OperationalError:
            pass

    latest = batches[-1] if batches else None
    return {
        "question": "Soal 4c",
        "phase": phase,
        "captured_at_utc": utc_now(),
        "database": db_path,
        "progress": progress_path,
        "checkpoint": checkpoint,
        "batch_records": len(batches),
        "latest_batch_id": latest.get("batchId") if latest else None,
        "latest_source_offsets": latest.get("sources", []) if latest else [],
        "sqlite_window_rows": row_count,
        "sqlite_total_edits": total_edits,
        "sqlite_bot_edits": bot_edits,
        "sqlite_max_batch_id": max_batch,
        "duplicate_window_keys": duplicate_keys,
        "stream_runs": runs,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit Structured Streaming recovery")
    parser.add_argument("--db", default="results/streaming.sqlite")
    parser.add_argument("--progress", default="results/progress_10s.jsonl")
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument(
        "--phase",
        choices=["before_stop", "after_restart", "audit"],
        default="audit",
    )
    parser.add_argument("--output", default="results/streaming_recovery_audit.json")
    args = parser.parse_args()
    result = capture(args.db, args.progress, args.checkpoint, args.phase)
    write_json(args.output, result)
    print_section("SOAL 4C", "Audit restart Structured Streaming")
    print_rows(
        [
            ("Phase", result["phase"]),
            ("Checkpoint", result["checkpoint"]),
            ("Batch records", result["batch_records"]),
            ("Latest batch ID", result["latest_batch_id"]),
            ("SQLite window rows", result["sqlite_window_rows"]),
            ("SQLite total edits", result["sqlite_total_edits"]),
            ("Duplicate window keys", result["duplicate_window_keys"]),
        ]
    )
    print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
