"""Read Spark event logs for the metrics required by the UTS report."""

from __future__ import annotations

import gzip
import json
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable


def new_event_log_files(directory: str | Path, known_names: set[str]) -> list[Path]:
    """Return event-log files created or updated after an application starts."""
    folder = Path(directory)
    if not folder.exists():
        return []
    candidates = [
        path
        for path in folder.rglob("*")
        if (
            path.is_file()
            and path.name.startswith("events_")
            and path.name not in known_names
            and path.stat().st_size > 0
        )
    ]
    return sorted(candidates)


def _open_text(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("r", encoding="utf-8")


def _metric_value(metrics: dict[str, Any], key: str) -> int:
    value = metrics.get(key, 0)
    return int(value or 0)


def read_stage_shuffle_metrics(paths: Iterable[str | Path]) -> dict[str, dict[str, int]]:
    """Aggregate successful task shuffle bytes by stage and stage attempt."""
    attempts: dict[tuple[int, int], dict[str, int]] = defaultdict(
        lambda: {
            "tasks": 0,
            "shuffle_read_bytes": 0,
            "shuffle_write_bytes": 0,
            "shuffle_read_records": 0,
            "shuffle_write_records": 0,
        }
    )

    for raw_path in paths:
        path = Path(raw_path)
        try:
            handle = _open_text(path)
        except OSError:
            continue
        with handle:
            for line in handle:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("Event") != "SparkListenerTaskEnd":
                    continue
                reason = event.get("Task End Reason")
                if isinstance(reason, dict):
                    reason = reason.get("Reason")
                if reason not in (None, "Success"):
                    continue
                stage_id = int(event.get("Stage ID", -1))
                attempt_id = int(event.get("Stage Attempt ID", 0))
                if stage_id < 0:
                    continue
                metrics = event.get("Task Metrics") or {}
                read = metrics.get("Shuffle Read Metrics") or {}
                write = metrics.get("Shuffle Write Metrics") or {}
                aggregate = attempts[(stage_id, attempt_id)]
                aggregate["tasks"] += 1
                aggregate["shuffle_read_bytes"] += (
                    _metric_value(read, "Remote Bytes Read")
                    + _metric_value(read, "Local Bytes Read")
                )
                aggregate["shuffle_write_bytes"] += _metric_value(
                    write, "Shuffle Bytes Written"
                )
                aggregate["shuffle_read_records"] += _metric_value(
                    read, "Total Records Read"
                )
                aggregate["shuffle_write_records"] += _metric_value(
                    write, "Shuffle Records Written"
                )

    selected: dict[int, tuple[int, dict[str, int]]] = {}
    for (stage_id, attempt_id), metrics in attempts.items():
        current = selected.get(stage_id)
        if current is None or attempt_id > current[0]:
            selected[stage_id] = (attempt_id, metrics)

    return {
        str(stage_id): {"stage_attempt_id": attempt_id, **metrics}
        for stage_id, (attempt_id, metrics) in sorted(selected.items())
    }


def metrics_for_actions(
    action_stage_ids: dict[str, list[int]],
    stage_metrics: dict[str, dict[str, int]],
) -> dict[str, dict[str, Any]]:
    """Attach stage-level shuffle metrics to each measured action."""
    result: dict[str, dict[str, Any]] = {}
    for label, stage_ids in action_stage_ids.items():
        selected = [
            stage_metrics[str(stage_id)]
            for stage_id in stage_ids
            if str(stage_id) in stage_metrics
        ]
        result[label] = {
            "status": "available" if selected else "not_available",
            "stages": {
                str(stage_id): stage_metrics[str(stage_id)]
                for stage_id in stage_ids
                if str(stage_id) in stage_metrics
            },
            "shuffle_read_bytes": sum(item["shuffle_read_bytes"] for item in selected),
            "shuffle_write_bytes": sum(item["shuffle_write_bytes"] for item in selected),
            "shuffle_read_records": sum(item["shuffle_read_records"] for item in selected),
            "shuffle_write_records": sum(item["shuffle_write_records"] for item in selected),
        }
        if not selected:
            result[label]["reason"] = (
                "Spark event log did not contain successful task metrics "
                "for these stages."
            )
    return result
