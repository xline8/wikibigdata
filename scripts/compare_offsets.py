"""Compare two Kafka watermark snapshots."""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
from typing import Any

from reporting import print_rows, print_section, write_json


def load_snapshot(path: str | Path) -> dict[str, Any]:
    import json

    return json.loads(Path(path).read_text(encoding="utf-8"))


def compare(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """Calculate newly written messages from two offset snapshots."""
    partitions: dict[str, dict[str, int]] = {}
    total_new = 0
    for partition in sorted(
        set(before.get("partitions", {})) | set(after.get("partitions", {})),
        key=int,
    ):
        old = before.get("partitions", {}).get(partition, {}).get("next_offset", 0)
        new = after.get("partitions", {}).get(partition, {}).get("next_offset", 0)
        delta = new - old
        partitions[partition] = {
            "before_next_offset": old,
            "after_next_offset": new,
            "new_messages": delta,
        }
        total_new += delta

    before_time = datetime.fromisoformat(before["timestamp_utc"])
    after_time = datetime.fromisoformat(after["timestamp_utc"])
    elapsed = max((after_time - before_time).total_seconds(), 0.0)
    return {
        "topic": after.get("topic", before.get("topic")),
        "before": before["timestamp_utc"],
        "after": after["timestamp_utc"],
        "elapsed_s": round(elapsed, 2),
        "partitions": partitions,
        "new_messages": total_new,
        "rate_msg_per_s": round(total_new / elapsed, 2) if elapsed else 0.0,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare Kafka offset snapshots")
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("--output")
    args = parser.parse_args()

    result = compare(load_snapshot(args.before), load_snapshot(args.after))
    if args.output:
        write_json(args.output, result)

    print_section("SOAL 1B", "Pertambahan pesan Kafka")
    print_rows(
        [
            ("Topic", result["topic"]),
            ("Durasi pengamatan (detik)", result["elapsed_s"]),
            ("Pesan baru", result["new_messages"]),
            ("Rate rata-rata (msg/s)", result["rate_msg_per_s"]),
        ]
    )
    print("Partition | Before(next) | After(next) | New messages")
    for partition, values in result["partitions"].items():
        print(
            f"{partition:>9} | {values['before_next_offset']:>12} | "
            f"{values['after_next_offset']:>11} | {values['new_messages']:>12}"
        )
    if args.output:
        print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
