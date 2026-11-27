"""Summarize trigger progress files for Soal 4b."""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path
from typing import Any

from reporting import print_rows, print_section, write_json


def load_batches(path: str | Path) -> list[dict[str, Any]]:
    """Read only batch records; run-start and run-stop records are metadata."""
    rows: list[dict[str, Any]] = []
    positions: dict[tuple[Any, Any], int] = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        if record.get("record_type", "batch") == "batch":
            run_id = record.get("run_id")
            batch_id = record.get("batchId")

            # Spark progress files can contain repeated records for the same
            # run and batch. Keep the latest copy, but do not collapse records
            # that do not carry enough identity to prove they are duplicates.
            if run_id is None or batch_id is None:
                rows.append(record)
                continue

            key = (run_id, batch_id)
            if key in positions:
                rows[positions[key]] = record
            else:
                positions[key] = len(rows)
                rows.append(record)
    return rows


def mean_field(rows: list[dict[str, Any]], field: str) -> float | None:
    values = [float(row[field]) for row in rows if row.get(field) is not None]
    return round(statistics.mean(values), 2) if values else None


def summarize(path: str | Path) -> dict[str, Any]:
    rows = load_batches(path)
    non_empty = [row for row in rows if row.get("numInputRows", 0) > 0]
    return {
        "file": str(path),
        "total_batches": len(rows),
        "batches_with_input": len(non_empty),
        "empty_batches": len(rows) - len(non_empty),
        "mean_input_rows_per_sec": mean_field(non_empty, "inputRowsPerSecond"),
        "mean_processed_rows_per_sec": mean_field(non_empty, "processedRowsPerSecond"),
        "mean_batch_duration_ms": mean_field(non_empty, "batchDurationMs"),
        "total_input_rows": sum(int(row.get("numInputRows", 0) or 0) for row in rows),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare trigger 10s and 30s")
    parser.add_argument("files", nargs="+")
    parser.add_argument("--output")
    args = parser.parse_args()
    summaries = [summarize(path) for path in args.files]
    if args.output:
        write_json(args.output, {"question": "Soal 4b", "files": summaries})

    print_section("SOAL 4B", "Perbandingan trigger Structured Streaming")
    print(
        "File | Total batch | Batch berisi input | Batch kosong | "
        "Mean input rows/s | Mean processed rows/s | Mean duration ms"
    )
    for item in summaries:
        print(
            f"{item['file']} | {item['total_batches']} | "
            f"{item['batches_with_input']} | {item['empty_batches']} | "
            f"{item['mean_input_rows_per_sec']} | "
            f"{item['mean_processed_rows_per_sec']} | "
            f"{item['mean_batch_duration_ms']}"
        )
        print_rows([("Total input rows", item["total_input_rows"])])
    if args.output:
        print(f"Berkas hasil: {args.output}")


if __name__ == "__main__":
    main()
