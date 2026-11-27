"""RDD experiments for Soal 2 with report-ready output."""

from __future__ import annotations

import argparse
import json
import re
import time
from operator import add
from pathlib import Path
from typing import Any, Callable

from pyspark import SparkConf, SparkContext, StorageLevel

from reporting import print_section, print_rows, write_json
from spark_metrics import metrics_for_actions, new_event_log_files, read_stage_shuffle_metrics

STOPWORDS = set(
    """yang dan di ke dari untuk pada dalam dengan adalah ini itu atau juga tidak ada
    oleh sebagai karena sudah telah bisa dapat agar hingga antara tentang setelah
    sebelum kalau namun saat ketika serta jadi saja para sebuah yaitu the and a an
    of to for in on with by is was were it its from this that at be as or your not
    you has have""".split()
)


def parse_line(line: str, bad_acc=None) -> dict[str, Any] | None:
    try:
        value = json.loads(line)
        if not isinstance(value, dict):
            raise ValueError("JSON root is not object")
        return value
    except (json.JSONDecodeError, TypeError, UnicodeDecodeError, ValueError):
        if bad_acc is not None:
            bad_acc.add(1)
        return None


def is_human_edit(event: dict[str, Any] | None) -> bool:
    return bool(
        event
        and event.get("type") == "edit"
        and event.get("bot") is False
        and event.get("wiki")
    )


def comment_words(text: str | None) -> list[str]:
    words = re.findall(r"[^\W\d_]{3,}", (text or "").lower(), re.UNICODE)
    return [word for word in words if word not in STOPWORDS]


def measure_action(
    spark_context: SparkContext,
    label: str,
    purpose: str,
    action: Callable[[], Any],
) -> tuple[Any, dict[str, Any]]:
    group = f"{label}-{time.monotonic_ns()}"
    spark_context.setJobGroup(group, purpose)
    started = time.perf_counter()
    result = action()
    elapsed = time.perf_counter() - started
    tracker = spark_context.statusTracker()
    job_ids = list(tracker.getJobIdsForGroup(group))
    stage_ids: set[int] = set()
    task_count = 0
    for job_id in job_ids:
        job_info = tracker.getJobInfo(job_id)
        if job_info:
            stage_ids.update(job_info.stageIds)
    for stage_id in stage_ids:
        stage_info = tracker.getStageInfo(stage_id)
        if stage_info:
            task_count += stage_info.numTasks

    metrics = {
        "label": label,
        "purpose": purpose,
        "seconds": round(elapsed, 4),
        "jobs": len(job_ids),
        "stages": len(stage_ids),
        "tasks": task_count,
        "spark_job_ids": job_ids,
        "spark_stage_ids": sorted(stage_ids),
    }
    print(
        f"action={label} seconds={elapsed:.3f} jobs={len(job_ids)} "
        f"stages={len(stage_ids)} tasks={task_count}",
        flush=True,
    )
    return result, metrics


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the UTS RDD analysis")
    parser.add_argument("--input", default="results/snapshot.jsonl")
    parser.add_argument("--output", default="results/rdd_results.json")
    parser.add_argument("--min-partitions", type=int, default=6)
    parser.add_argument("--event-log-dir", default="results/spark-events/rdd")
    return parser


def create_context(event_log_dir: Path) -> SparkContext:
    event_log_dir.mkdir(parents=True, exist_ok=True)
    conf = (
        SparkConf()
        .setAppName("ST153-RDD-Analysis")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.compress", "false")
        .set("spark.eventLog.dir", event_log_dir.resolve().as_uri())
    )
    context = SparkContext.getOrCreate(conf)
    context.setLogLevel("WARN")
    return context


def operation_classification() -> dict[str, dict[str, str]]:
    return {
        "map": {"kind": "narrow", "reason": "setiap record diproses pada partition asal"},
        "filter": {"kind": "narrow", "reason": "record tidak perlu berpindah partition"},
        "flatMap": {"kind": "narrow", "reason": "record diubah menjadi beberapa output lokal"},
        "reduceByKey": {
            "kind": "wide",
            "reason": "nilai dengan key sama dikumpulkan melalui shuffle",
        },
        "groupByKey": {"kind": "wide", "reason": "semua nilai untuk key dikirim melalui shuffle"},
        "takeOrdered": {
            "kind": "action",
            "reason": "memicu eksekusi RDD dan mengembalikan hasil ke driver",
        },
    }


def print_report(result: dict[str, Any], output: str) -> None:
    print_section("SOAL 2A", "Parsing JSONL dan distribusi partition")
    print_rows(
        [
            ("Snapshot lines", result["snapshot_lines"]),
            ("JSON rusak", result["broken_json_lines"]),
            ("JSON valid", result["valid_lines"]),
            ("Jumlah partition", result["partitioning"]["count"]),
            ("Jumlah record per partition", result["partitioning"]["element_counts"]),
        ]
    )

    print_section("SOAL 2B", "Ranking menggunakan operasi RDD")
    print("Top 10 wiki edit manusia:", json.dumps(result["top10_human_wikis"], ensure_ascii=False))
    print("Top 10 halaman idwiki:", json.dumps(result["top10_idwiki_pages"], ensure_ascii=False))
    print(
        "Top 15 kata komentar idwiki:",
        json.dumps(result["top15_idwiki_words"], ensure_ascii=False),
    )

    print_section("SOAL 2C", "Perbandingan reduceByKey dan groupByKey")
    comparison = result["reduce_vs_group"]
    print_rows(
        [
            ("Hasil hitungan sama", comparison["same_result"]),
            ("reduceByKey (detik)", comparison["reduceByKey"]["seconds"]),
            ("groupByKey (detik)", comparison["groupByKey"]["seconds"]),
            ("reduceByKey shuffle", result["shuffle_metrics"].get("top10_human_wikis_reduceByKey")),
            ("groupByKey shuffle", result["shuffle_metrics"].get("top10_human_wikis_groupByKey")),
        ]
    )

    print_section("SOAL 2D", "Lineage, Job-Stage-Task, dan cache")
    print("RDD lineage:")
    print(result["lineage"])
    print("Action | Jobs | Stages | Tasks")
    for metric in result["action_metrics"]:
        print(
            f"{metric['label']} | {metric['jobs']} | "
            f"{metric['stages']} | {metric['tasks']}"
        )
    for name in ("uncached_1", "uncached_2", "cached_cold", "cached_hot"):
        metric = result["metrics"][name]
        print(
            f"{name}: {metric['seconds']} detik, jobs={metric['jobs']}, "
            f"stages={metric['stages']}, tasks={metric['tasks']}"
        )
    print(f"Berkas hasil: {output}")


def run(args: argparse.Namespace) -> dict[str, Any]:
    event_log_dir = Path(args.event_log_dir).resolve()
    known_event_logs = (
        {path.name for path in event_log_dir.iterdir()}
        if event_log_dir.exists()
        else set()
    )
    spark_context = create_context(event_log_dir)
    bad_lines = spark_context.accumulator(0)
    raw = spark_context.textFile(args.input, minPartitions=args.min_partitions)
    parsed = raw.map(lambda line: parse_line(line, bad_lines)).persist(StorageLevel.MEMORY_AND_DISK)
    action_metrics: list[dict[str, Any]] = []
    action_stage_ids: dict[str, list[int]] = {}
    result: dict[str, Any] | None = None
    try:
        total, parse_metric = measure_action(
            spark_context,
            "parse_and_count",
            "Soal 2a: hitung baris dan accumulator JSON rusak",
            parsed.count,
        )
        action_metrics.append(parse_metric)
        action_stage_ids[parse_metric["label"]] = parse_metric["spark_stage_ids"]

        partition_sizes, partition_metric = measure_action(
            spark_context,
            "partition_distribution",
            "Soal 2a: hitung isi setiap partition dengan glom",
            lambda: parsed.glom().map(len).collect(),
        )
        action_metrics.append(partition_metric)
        action_stage_ids[partition_metric["label"]] = partition_metric["spark_stage_ids"]

        valid = parsed.filter(lambda value: value is not None)
        human_events = valid.filter(is_human_edit)
        wiki_pairs = human_events.map(lambda event: (event["wiki"], 1))
        reduced = wiki_pairs.reduceByKey(add)
        grouped = wiki_pairs.groupByKey().mapValues(sum)

        top_wikis, reduce_metric = measure_action(
            spark_context,
            "top10_human_wikis_reduceByKey",
            "Soal 2b/2c: ranking wiki dengan reduceByKey",
            lambda: reduced.takeOrdered(10, key=lambda item: (-item[1], item[0])),
        )
        action_metrics.append(reduce_metric)
        action_stage_ids[reduce_metric["label"]] = reduce_metric["spark_stage_ids"]

        grouped_wikis, group_metric = measure_action(
            spark_context,
            "top10_human_wikis_groupByKey",
            "Soal 2c: ranking wiki dengan groupByKey lalu mapValues(sum)",
            lambda: grouped.takeOrdered(10, key=lambda item: (-item[1], item[0])),
        )
        action_metrics.append(group_metric)
        action_stage_ids[group_metric["label"]] = group_metric["spark_stage_ids"]
        if top_wikis != grouped_wikis:
            raise AssertionError("reduceByKey dan groupByKey menghasilkan hitungan berbeda")

        pages_rdd = (
            valid.filter(
                lambda event: event.get("type") == "edit"
                and event.get("wiki") == "idwiki"
                and event.get("title")
            )
            .map(lambda event: (event["title"], 1))
            .reduceByKey(add)
        )
        pages, pages_metric = measure_action(
            spark_context,
            "top10_idwiki_pages",
            "Soal 2b: top halaman idwiki",
            lambda: pages_rdd.takeOrdered(10, key=lambda item: (-item[1], item[0])),
        )
        action_metrics.append(pages_metric)
        action_stage_ids[pages_metric["label"]] = pages_metric["spark_stage_ids"]

        words_rdd = (
            valid.filter(
                lambda event: event.get("type") == "edit"
                and event.get("wiki") == "idwiki"
            )
            .flatMap(lambda event: comment_words(event.get("comment")))
            .map(lambda word: (word, 1))
            .reduceByKey(add)
        )
        words, words_metric = measure_action(
            spark_context,
            "top15_idwiki_comment_words",
            "Soal 2b: top kata komentar idwiki setelah stopwords",
            lambda: words_rdd.takeOrdered(15, key=lambda item: (-item[1], item[0])),
        )
        action_metrics.append(words_metric)
        action_stage_ids[words_metric["label"]] = words_metric["spark_stage_ids"]

        uncached = raw.map(parse_line).filter(lambda value: value is not None)
        _, uncached_one = measure_action(
            spark_context,
            "uncached_1",
            "Soal 2d: action pertama tanpa cache",
            uncached.count,
        )
        _, uncached_two = measure_action(
            spark_context,
            "uncached_2",
            "Soal 2d: action kedua tanpa cache",
            uncached.count,
        )
        cached = (
            raw.map(parse_line)
            .filter(lambda value: value is not None)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        _, cached_cold = measure_action(
            spark_context,
            "cached_cold",
            "Soal 2d: action pertama dengan cache",
            cached.count,
        )
        _, cached_hot = measure_action(
            spark_context,
            "cached_hot",
            "Soal 2d: action kedua dengan cache",
            cached.count,
        )
        cached.unpersist()
        for metric in (uncached_one, uncached_two, cached_cold, cached_hot):
            action_metrics.append(metric)
            action_stage_ids[metric["label"]] = metric["spark_stage_ids"]

        lineage = reduced.toDebugString()
        lineage_text = (
            lineage.decode("utf-8", errors="replace")
            if isinstance(lineage, bytes)
            else str(lineage)
        )
        minimum = min(partition_sizes) if partition_sizes else 0
        maximum = max(partition_sizes) if partition_sizes else 0
        result = {
            "question": "Soal 2",
            "snapshot_lines": total,
            "broken_json_lines": bad_lines.value,
            "valid_lines": total - bad_lines.value,
            "partitioning": {
                "count": parsed.getNumPartitions(),
                "element_counts": partition_sizes,
                "minimum": minimum,
                "maximum": maximum,
                "average": (
                    round(sum(partition_sizes) / len(partition_sizes), 2)
                    if partition_sizes
                    else 0
                ),
                "max_to_min_ratio": round(maximum / minimum, 3) if minimum else None,
            },
            "top10_human_wikis": [{"wiki": key, "human_edits": value} for key, value in top_wikis],
            "top10_idwiki_pages": [{"title": key, "edits": value} for key, value in pages],
            "top15_idwiki_words": [{"word": key, "frequency": value} for key, value in words],
            "reduce_vs_group": {
                "same_result": True,
                "reduceByKey": reduce_metric,
                "groupByKey": group_metric,
            },
            "lineage": lineage_text,
            "operation_classification": operation_classification(),
            "metrics": {metric["label"]: metric for metric in action_metrics},
            "action_metrics": action_metrics,
            "job_stage_task_table": [
                {
                    "action": metric["label"],
                    "jobs": metric["jobs"],
                    "stages": metric["stages"],
                    "tasks": metric["tasks"],
                }
                for metric in action_metrics
            ],
            "action_stage_ids": action_stage_ids,
        }
    finally:
        parsed.unpersist()
        spark_context.stop()

    event_logs = new_event_log_files(event_log_dir, known_event_logs)
    stage_metrics = read_stage_shuffle_metrics(event_logs)
    if result is None:
        raise RuntimeError("RDD analysis tidak menghasilkan report")
    result["event_log_files"] = [str(path) for path in event_logs]
    result["shuffle_metrics"] = metrics_for_actions(action_stage_ids, stage_metrics)
    write_json(args.output, result)
    print_report(result, args.output)
    return result


def main() -> None:
    run(build_parser().parse_args())


if __name__ == "__main__":
    main()
