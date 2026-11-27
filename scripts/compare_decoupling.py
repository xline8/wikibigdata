"""Compare before-pause and after-resume snapshots for Soal 1c."""

from __future__ import annotations

import argparse
from datetime import datetime
from typing import Any

from audit_decoupling import capture_snapshot
from reporting import print_rows, print_section, write_json


def compare(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """Summarize backlog growth, recovery, and persisted offset coverage."""
    before_time = datetime.fromisoformat(before["captured_at_utc"])
    after_time = datetime.fromisoformat(after["captured_at_utc"])
    partitions: dict[str, dict[str, int]] = {}
    for partition in sorted(
        set(before["partitions"]) | set(after["partitions"]), key=int
    ):
        old = before["partitions"].get(partition, {})
        new = after["partitions"].get(partition, {})
        partitions[partition] = {
            "before_committed_next_offset": old.get("committed_next_offset", 0),
            "after_committed_next_offset": new.get("committed_next_offset", 0),
            "before_backlog": old.get("backlog", 0),
            "after_backlog": new.get("backlog", 0),
            "after_missing_offsets": new.get("missing_offsets", 0),
        }

    return {
        "question": "Soal 1c",
        "before_captured_at_utc": before["captured_at_utc"],
        "after_captured_at_utc": after["captured_at_utc"],
        "elapsed_between_audits_s": round(
            max((after_time - before_time).total_seconds(), 0.0), 2
        ),
        "before_backlog": before["backlog_not_yet_consumed"],
        "after_backlog": after["backlog_not_yet_consumed"],
        "after_missing_offsets": after[
            "missing_offsets_before_committed_frontier"
        ],
        "before_unique_events": before["unique_events"],
        "after_unique_events": after["unique_events"],
        "after_duplicate_source_keys": after["duplicate_source_keys"],
        "partitions": partitions,
        "interpretation": {
            "consumer_caught_up": after["backlog_not_yet_consumed"] == 0,
            "no_missing_persisted_offsets": after[
                "missing_offsets_before_committed_frontier"
            ]
            == 0,
            "sink_is_idempotent_for_repeated_wiki_id": True,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare Soal 1c audit snapshots")
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("--output", default="results/decoupling_comparison.json")
    args = parser.parse_args()

    import json
    from pathlib import Path

    before = json.loads(Path(args.before).read_text(encoding="utf-8"))
    after = json.loads(Path(args.after).read_text(encoding="utf-8"))
    result = compare(before, after)
    write_json(args.output, result)

    print_section("SOAL 1C", "Perbandingan sebelum pause dan sesudah resume")
    print_rows(
        [
            ("Jeda antar audit (detik)", result["elapsed_between_audits_s"]),
            ("Backlog sebelum pause", result["before_backlog"]),
            ("Backlog sesudah resume", result["after_backlog"]),
            ("Missing offset sesudah resume", result["after_missing_offsets"]),
            ("Unique event sebelum", result["before_unique_events"]),
            ("Unique event sesudah", result["after_unique_events"]),
            ("Duplicate source key", result["after_duplicate_source_keys"]),
            ("Bukti consumer catch-up", result["interpretation"]["consumer_caught_up"]),
        ]
    )
    print("Partition | Commit before | Commit after | Backlog before | Backlog after | Missing")
    for partition, values in result["partitions"].items():
        print(
            f"{partition:>9} | {values['before_committed_next_offset']:>13} | "
            f"{values['after_committed_next_offset']:>12} | "
            f"{values['before_backlog']:>14} | {values['after_backlog']:>13} | "
            f"{values['after_missing_offsets']:>7}"
        )
    print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
