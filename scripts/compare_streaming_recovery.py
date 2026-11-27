"""Compare before-stop and after-restart snapshots for Soal 4c."""

from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from reporting import print_rows, print_section, write_json


def compare(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    before_time = datetime.fromisoformat(before["captured_at_utc"])
    after_time = datetime.fromisoformat(after["captured_at_utc"])
    before_batch = before["latest_batch_id"]
    after_batch = after["latest_batch_id"]
    batch_advanced = (
        before_batch is not None
        and after_batch is not None
        and after_batch > before_batch
    )
    offsets_advanced = before.get("latest_source_offsets") != after.get("latest_source_offsets")
    return {
        "question": "Soal 4c",
        "before_captured_at_utc": before["captured_at_utc"],
        "after_captured_at_utc": after["captured_at_utc"],
        "elapsed_between_audits_s": round(
            max((after_time - before_time).total_seconds(), 0.0), 2
        ),
        "same_checkpoint": before["checkpoint"] == after["checkpoint"],
        "before_latest_batch_id": before["latest_batch_id"],
        "after_latest_batch_id": after["latest_batch_id"],
        "before_sqlite_window_rows": before["sqlite_window_rows"],
        "after_sqlite_window_rows": after["sqlite_window_rows"],
        "new_sqlite_window_rows": after["sqlite_window_rows"] - before["sqlite_window_rows"],
        "before_total_edits": before["sqlite_total_edits"],
        "after_total_edits": after["sqlite_total_edits"],
        "duplicate_window_keys_after": after["duplicate_window_keys"],
        "interpretation": {
            "checkpoint_reused": before["checkpoint"] == after["checkpoint"],
            "batch_id_advanced": batch_advanced,
            "source_offsets_advanced": offsets_advanced,
            "sink_has_no_duplicate_window_keys": after["duplicate_window_keys"] == 0,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare streaming recovery snapshots")
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("--output", default="results/streaming_recovery_comparison.json")
    args = parser.parse_args()
    before = json.loads(Path(args.before).read_text(encoding="utf-8"))
    after = json.loads(Path(args.after).read_text(encoding="utf-8"))
    result = compare(before, after)
    write_json(args.output, result)

    print_section("SOAL 4C", "Perbandingan sebelum stop dan sesudah restart")
    print_rows(
        [
            ("Checkpoint sama", result["same_checkpoint"]),
            ("Batch terakhir sebelum", result["before_latest_batch_id"]),
            ("Batch terakhir sesudah", result["after_latest_batch_id"]),
            ("Batch ID bertambah", result["interpretation"]["batch_id_advanced"]),
            ("Source offset bertambah", result["interpretation"]["source_offsets_advanced"]),
            ("Window rows baru", result["new_sqlite_window_rows"]),
            ("Total edit sebelum", result["before_total_edits"]),
            ("Total edit sesudah", result["after_total_edits"]),
            ("Duplicate window key sesudah", result["duplicate_window_keys_after"]),
        ]
    )
    print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
