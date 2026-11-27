"""DataFrame and SQL experiments for Soal 3."""

from __future__ import annotations

import argparse
import io
import json
import math
import statistics
import time
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from pyspark import SparkConf
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from reporting import print_rows, print_section, write_json
from spark_metrics import metrics_for_actions, new_event_log_files, read_stage_shuffle_metrics

EVENT_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField("wiki", StringType()),
        StructField("server_name", StringType()),
        StructField("title", StringType()),
        StructField("namespace", IntegerType()),
        StructField("user", StringType()),
        StructField("bot", BooleanType()),
        StructField("minor", BooleanType()),
        StructField("timestamp", LongType()),
        StructField(
            "length",
            StructType(
                [StructField("old", LongType()), StructField("new", LongType())]
            ),
        ),
        StructField("comment", StringType()),
        StructField("_corrupt_record", StringType()),
    ]
)

Q_PER_MINUTE = """
WITH top5 AS (
    SELECT wiki
    FROM events
    WHERE type = 'edit'
    GROUP BY wiki
    ORDER BY COUNT(*) DESC
    LIMIT 5
)
SELECT date_trunc('minute', e.event_time) AS minute_utc,
       e.wiki,
       COUNT(*) AS total_edits
FROM events e
JOIN top5 t ON e.wiki = t.wiki
WHERE e.type = 'edit'
GROUP BY date_trunc('minute', e.event_time), e.wiki
ORDER BY minute_utc DESC, total_edits DESC
"""

Q_BOT = """
SELECT wiki,
       COUNT(*) AS total_edits,
       SUM(CASE WHEN bot = true THEN 1 ELSE 0 END) AS bot_edits,
       SUM(CASE WHEN bot = false THEN 1 ELSE 0 END) AS human_edits,
       ROUND(100.0 * SUM(CASE WHEN bot = true THEN 1 ELSE 0 END) / COUNT(*), 2) AS bot_pct,
       ROUND(100.0 * SUM(CASE WHEN bot = false THEN 1 ELSE 0 END) / COUNT(*), 2) AS human_pct
FROM events
WHERE type = 'edit'
GROUP BY wiki
ORDER BY total_edits DESC
"""

Q_BYTES = """
SELECT type,
       COUNT(*) AS n,
       ROUND(AVG(ABS(selisih_byte)), 2) AS mean_abs_change,
       percentile_approx(ABS(selisih_byte), 0.5, 10000) AS median_abs_change
FROM events
WHERE selisih_byte IS NOT NULL
GROUP BY type
ORDER BY n DESC
"""

Q_EDITORS = """
SELECT title,
       COUNT(DISTINCT user) AS distinct_editors,
       COUNT(*) AS total_edits
FROM events
WHERE wiki = 'idwiki' AND type = 'edit' AND title <> '' AND user <> ''
GROUP BY title
ORDER BY distinct_editors DESC, total_edits DESC
LIMIT 10
"""

Q_OPT = """
SELECT wiki,
       type,
       COUNT(*) AS events,
       SUM(CASE WHEN bot THEN 1 ELSE 0 END) AS bot_events
FROM events
GROUP BY wiki, type
ORDER BY events DESC
LIMIT 100
"""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the UTS DataFrame and SQL analysis")
    parser.add_argument("--input", default="results/snapshot.jsonl")
    parser.add_argument("--output", default="results/df_results.json")
    parser.add_argument("--dashboard-json", default="dashboard/batch_results.json")
    parser.add_argument("--rdd-results", default="results/rdd_results.json")
    parser.add_argument("--explain-output", default="results/df_query_plan.txt")
    parser.add_argument("--event-log-dir", default="results/spark-events/sql")
    parser.add_argument("--benchmark-repeats", type=int, default=3)
    parser.add_argument("--baseline-shuffle-partitions", type=int, default=12)
    parser.add_argument("--optimized-shuffle-partitions", type=int, default=6)
    return parser


def create_spark(event_log_dir: Path) -> SparkSession:
    event_log_dir.mkdir(parents=True, exist_ok=True)
    conf = (
        SparkConf()
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.compress", "false")
        .set("spark.eventLog.dir", event_log_dir.resolve().as_uri())
    )
    return (
        SparkSession.builder.config(conf=conf)
        .appName("ST153-DataFrame-SQL")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def measure_query(
    spark: SparkSession,
    label: str,
    sql: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    context = spark.sparkContext
    group = f"{label}-{time.monotonic_ns()}"
    context.setJobGroup(group, label)
    started = time.perf_counter()
    rows = [row.asDict(recursive=True) for row in spark.sql(sql).collect()]
    elapsed = time.perf_counter() - started
    tracker = context.statusTracker()
    job_ids = list(tracker.getJobIdsForGroup(group))
    stage_ids: set[int] = set()
    tasks = 0
    for job_id in job_ids:
        job_info = tracker.getJobInfo(job_id)
        if job_info:
            stage_ids.update(job_info.stageIds)
    for stage_id in stage_ids:
        stage_info = tracker.getStageInfo(stage_id)
        if stage_info:
            tasks += stage_info.numTasks
    metric = {
        "label": label,
        "seconds": round(elapsed, 4),
        "jobs": len(job_ids),
        "stages": len(stage_ids),
        "tasks": tasks,
        "spark_job_ids": job_ids,
        "spark_stage_ids": sorted(stage_ids),
    }
    print(f"query={label} seconds={elapsed:.3f} rows={len(rows)}", flush=True)
    return rows, metric


def formatted_explain(spark: SparkSession, sql: str) -> str:
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        spark.sql(sql).explain("formatted")
    return buffer.getvalue()


def benchmark_query(
    spark: SparkSession,
    sql: str,
    label: str,
    repeats: int,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    samples: list[dict[str, Any]] = []
    for index in range(1, repeats + 1):
        _, metric = measure_query(spark, f"{label}_run{index}", sql)
        samples.append(metric)
    seconds = [metric["seconds"] for metric in samples]
    return {
        "samples_seconds": seconds,
        "median_seconds": round(statistics.median(seconds), 4),
        "repeats": repeats,
    }, samples


def print_report(result: dict[str, Any], output: str) -> None:
    print_section("SOAL 3A", "Schema DataFrame dan kolom turunan")
    print_rows(
        [
            ("Input rows", result["total_input_lines"]),
            ("Malformed rows", result["malformed_json_rows"]),
            ("Valid rows", result["valid_rows"]),
            ("Kolom tambahan", "event_time, selisih_byte"),
        ]
    )
    print_section("SOAL 3B", "Empat query SQL dan perbandingan RDD")
    for name, query in result["queries"].items():
        print(f"{name}: {len(query['rows'])} rows, {query['seconds']} detik")
        print(json.dumps(query["rows"][:5], ensure_ascii=False, default=str))
    print(f"RDD vs SQL konsisten: {result['rdd_sql_comparison']['consistent']}")

    print_section("SOAL 3C", "Deteksi spike pada window 5 menit")
    print_rows(
        [
            ("p99 jumlah edit", result["spikes"]["p99_edit_count"]),
            ("Ambang k", result["spikes"]["k"]),
            ("Window yang disimpan", len(result["spikes"]["rows_limited_100"])),
        ]
    )

    print_section("SOAL 3D", "Physical plan dan optimasi shuffle")
    print_rows(
        [
            ("Physical plan", result["physical_plan"]["path"]),
            ("Plan memuat Exchange", result["physical_plan"]["contains_exchange"]),
            ("Plan memuat HashAggregate", result["physical_plan"]["contains_hash_aggregate"]),
            (
                "Baseline median (detik)",
                result["shuffle_partition_comparison"]["baseline"]["median_seconds"],
            ),
            (
                "Optimized median (detik)",
                result["shuffle_partition_comparison"]["optimized"]["median_seconds"],
            ),
            ("Shuffle metrics", result["shuffle_metrics"].get("optimization_baseline_run1")),
        ]
    )
    print(f"Berkas hasil: {output}")


def run(args: argparse.Namespace) -> dict[str, Any]:
    event_log_dir = Path(args.event_log_dir).resolve()
    known_event_logs = (
        {path.name for path in event_log_dir.iterdir()}
        if event_log_dir.exists()
        else set()
    )
    spark = create_spark(event_log_dir)
    spark.sparkContext.setLogLevel("WARN")
    action_metrics: list[dict[str, Any]] = []
    action_stage_ids: dict[str, list[int]] = {}
    result: dict[str, Any] | None = None
    dfraw = None
    try:
        dfraw = (
            spark.read.schema(EVENT_SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .json(args.input)
            .cache()
        )
        total_input = dfraw.count()
        malformed = dfraw.filter(F.col("_corrupt_record").isNotNull()).count()
        df = (
            dfraw.filter(
                F.col("_corrupt_record").isNull()
                & F.col("id").isNotNull()
                & F.col("wiki").isNotNull()
                & F.col("timestamp").isNotNull()
            )
            .withColumn("event_time", F.to_timestamp(F.from_unixtime(F.col("timestamp"))))
            .withColumn(
                "selisih_byte",
                F.col("length.new") - F.coalesce(F.col("length.old"), F.lit(0)),
            )
        )
        valid_rows = df.count()
        df.createOrReplaceTempView("events")

        queries: dict[str, dict[str, Any]] = {}
        for name, query in (
            ("per_minute_top5", Q_PER_MINUTE),
            ("bot_human_pct", Q_BOT),
            ("byte_changes", Q_BYTES),
            ("unique_idwiki_editors", Q_EDITORS),
        ):
            rows, metric = measure_query(spark, name, query)
            queries[name] = {
                "sql": query,
                "seconds": metric["seconds"],
                "rows": rows,
                "metric": metric,
            }
            action_metrics.append(metric)
            action_stage_ids[metric["label"]] = metric["spark_stage_ids"]

        comparison = {"checked": False, "mismatches": [], "consistent": None}
        rdd_path = Path(args.rdd_results)
        if rdd_path.exists():
            rdd_result = json.loads(rdd_path.read_text(encoding="utf-8"))
            sql_counts = {
                row["wiki"]: row["human_edits"]
                for row in queries["bot_human_pct"]["rows"]
            }
            mismatches = [
                {
                    "wiki": row["wiki"],
                    "rdd": row["human_edits"],
                    "sql": sql_counts.get(row["wiki"]),
                }
                for row in rdd_result.get("top10_human_wikis", [])
                if sql_counts.get(row["wiki"]) != row["human_edits"]
            ]
            comparison = {"checked": True, "mismatches": mismatches, "consistent": not mismatches}

        windowed = (
            df.filter(F.col("type") == "edit")
            .groupBy("wiki", "title", F.window("event_time", "5 minutes"))
            .agg(F.count("*").alias("jumlah_edit"))
        )
        windowed.createOrReplaceTempView("page_windows")
        p99_row = spark.sql(
            "SELECT percentile_approx(jumlah_edit, 0.99, 10000) AS p99 FROM page_windows"
        ).first()
        p99 = p99_row.p99 if p99_row else None
        threshold = max(2, math.ceil(float(p99))) if p99 is not None else None
        flagged = []
        if threshold is not None:
            flagged = [
                row.asDict(recursive=True)
                for row in windowed.filter(F.col("jumlah_edit") >= threshold)
                .orderBy(F.desc("jumlah_edit"))
                .limit(100)
                .collect()
            ]

        plan_text = formatted_explain(spark, Q_OPT)
        explain_path = Path(args.explain_output)
        explain_path.parent.mkdir(parents=True, exist_ok=True)
        explain_path.write_text(plan_text, encoding="utf-8")
        original_partitions = spark.conf.get("spark.sql.shuffle.partitions")
        try:
            spark.conf.set("spark.sql.shuffle.partitions", str(args.baseline_shuffle_partitions))
            baseline, baseline_actions = benchmark_query(
                spark, Q_OPT, "optimization_baseline", args.benchmark_repeats
            )
            spark.conf.set("spark.sql.shuffle.partitions", str(args.optimized_shuffle_partitions))
            optimized, optimized_actions = benchmark_query(
                spark, Q_OPT, "optimization_optimized", args.benchmark_repeats
            )
        finally:
            spark.conf.set("spark.sql.shuffle.partitions", original_partitions)
        for metric in baseline_actions + optimized_actions:
            action_metrics.append(metric)
            action_stage_ids[metric["label"]] = metric["spark_stage_ids"]

        result = {
            "question": "Soal 3",
            "total_input_lines": total_input,
            "malformed_json_rows": malformed,
            "valid_rows": valid_rows,
            "queries": queries,
            "rdd_sql_comparison": comparison,
            "spikes": {
                "window": "5 minutes",
                "p99_edit_count": p99,
                "k": threshold,
                "rows_limited_100": flagged,
            },
            "physical_plan": {
                "path": args.explain_output,
                "contains_exchange": "Exchange" in plan_text,
                "contains_hash_aggregate": "HashAggregate" in plan_text,
            },
            "shuffle_partition_comparison": {
                "baseline_partitions": args.baseline_shuffle_partitions,
                "optimized_partitions": args.optimized_shuffle_partitions,
                "baseline": baseline,
                "optimized": optimized,
            },
            "action_metrics": action_metrics,
            "action_stage_ids": action_stage_ids,
        }
    finally:
        if dfraw is not None:
            dfraw.unpersist()
        spark.stop()

    event_logs = new_event_log_files(event_log_dir, known_event_logs)
    stage_metrics = read_stage_shuffle_metrics(event_logs)
    if result is None:
        raise RuntimeError("DataFrame/SQL analysis tidak menghasilkan report")
    result["event_log_files"] = [str(path) for path in event_logs]
    result["shuffle_metrics"] = metrics_for_actions(action_stage_ids, stage_metrics)
    write_json(args.output, result)

    dashboard_source = Path(args.rdd_results)
    dashboard = {
        "top_pages_idwiki": (
            json.loads(dashboard_source.read_text(encoding="utf-8")).get("top10_idwiki_pages", [])
            if dashboard_source.exists()
            else []
        ),
        "spikes_top100": result["spikes"]["rows_limited_100"],
        "threshold_k": threshold,
        "p99": p99,
    }
    write_json(args.dashboard_json, dashboard)
    print_report(result, args.output)
    return result


def main() -> None:
    run(build_parser().parse_args())


if __name__ == "__main__":
    main()
