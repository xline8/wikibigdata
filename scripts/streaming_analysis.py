"""Structured Streaming experiments for Soal 4."""

from __future__ import annotations

import argparse
import json
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from common import BROKER, TOPIC
from reporting import print_rows, print_section, utc_now

SCHEMA = StructType(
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
    ]
)


def init_sqlite(path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS wiki_windows (
                window_start TEXT NOT NULL,
                window_end TEXT NOT NULL,
                wiki TEXT NOT NULL,
                total_edits INTEGER NOT NULL,
                bot_edits INTEGER NOT NULL,
                bot_ratio REAL NOT NULL,
                batch_id INTEGER NOT NULL,
                PRIMARY KEY (window_start, window_end, wiki)
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS stream_runs (
                run_id TEXT PRIMARY KEY,
                started_at TEXT NOT NULL,
                stopped_at TEXT,
                status TEXT NOT NULL,
                checkpoint TEXT NOT NULL,
                progress_path TEXT NOT NULL,
                trigger_seconds INTEGER NOT NULL,
                source_deduplication INTEGER NOT NULL,
                error TEXT
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS stream_batch_log (
                run_id TEXT NOT NULL,
                batch_id INTEGER NOT NULL,
                processed_at TEXT NOT NULL,
                output_rows INTEGER NOT NULL,
                PRIMARY KEY (run_id, batch_id)
            )
            """
        )


def write_progress(path: str, record: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str))
        handle.write("\n")


def start_run(
    db_path: str,
    run_id: str,
    checkpoint: str,
    progress_path: str,
    trigger_seconds: int,
    source_deduplication: bool,
) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            """
            INSERT INTO stream_runs(
                run_id, started_at, status, checkpoint, progress_path,
                trigger_seconds, source_deduplication
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                utc_now(),
                "running",
                checkpoint,
                progress_path,
                trigger_seconds,
                int(source_deduplication),
            ),
        )


def finish_run(db_path: str, run_id: str, status: str, error: str | None) -> None:
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "UPDATE stream_runs SET stopped_at=?, status=?, error=? WHERE run_id=?",
            (utc_now(), status, error, run_id),
        )


def make_writer(db_path: str, run_id: str):
    """Return a foreachBatch writer for absolute update-mode aggregates."""

    def save_batch(batch_df, batch_id: int) -> None:
        count = 0
        preview: list[tuple[Any, ...]] = []
        with sqlite3.connect(db_path, timeout=30) as connection:
            for row in batch_df.toLocalIterator():
                window = row["window"]
                values = (
                    window["start"].isoformat(sep=" "),
                    window["end"].isoformat(sep=" "),
                    row["wiki"],
                    int(row["total_edits"]),
                    int(row["bot_edits"]),
                    float(row["bot_ratio"]),
                    int(batch_id),
                )
                connection.execute(
                    """
                    INSERT INTO wiki_windows(
                        window_start, window_end, wiki, total_edits,
                        bot_edits, bot_ratio, batch_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(window_start, window_end, wiki) DO UPDATE SET
                        total_edits=excluded.total_edits,
                        bot_edits=excluded.bot_edits,
                        bot_ratio=excluded.bot_ratio,
                        batch_id=excluded.batch_id
                    WHERE excluded.batch_id >= wiki_windows.batch_id
                    """,
                    values,
                )
                count += 1
                if len(preview) < 5:
                    preview.append(values)
            connection.execute(
                """
                INSERT OR REPLACE INTO stream_batch_log(
                    run_id, batch_id, processed_at, output_rows
                ) VALUES (?, ?, ?, ?)
                """,
                (run_id, int(batch_id), utc_now(), count),
            )
        print(
            f"batch={batch_id} output_rows={count} preview={preview}",
            flush=True,
        )

    return save_batch


def source_offsets(progress: dict[str, Any]) -> list[dict[str, Any]]:
    values = []
    for source in progress.get("sources") or []:
        values.append(
            {
                "description": source.get("description"),
                "start_offset": source.get("startOffset"),
                "end_offset": source.get("endOffset"),
                "num_input_rows": source.get("numInputRows"),
            }
        )
    return values


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the UTS Structured Streaming analysis")
    parser.add_argument("--trigger-seconds", type=int, choices=[10, 30], default=10)
    parser.add_argument("--checkpoint", default="/shared/wiki_uts/checkpoint/stream_main")
    parser.add_argument("--db", default="results/streaming.sqlite")
    parser.add_argument("--progress", default="results/progress_10s.jsonl")
    parser.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=500,
        help="Limit Kafka records per micro-batch so a live producer cannot create an unbounded first batch.",
    )
    parser.add_argument("--broker", default=BROKER)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument(
        "--deduplicate-source",
        dest="deduplicate_source",
        action="store_true",
        default=True,
        help="Deduplicate repeated wiki:id values within the watermark horizon.",
    )
    parser.add_argument(
        "--no-source-dedup",
        dest="deduplicate_source",
        action="store_false",
        help="Disable source-key deduplication for a diagnostic comparison.",
    )
    return parser


def run(args: argparse.Namespace) -> None:
    init_sqlite(args.db)
    run_id = uuid.uuid4().hex[:12]
    start_run(
        args.db,
        run_id,
        args.checkpoint,
        args.progress,
        args.trigger_seconds,
        args.deduplicate_source,
    )
    write_progress(
        args.progress,
        {
            "record_type": "run_start",
            "run_id": run_id,
            "timestamp": utc_now(),
            "checkpoint": args.checkpoint,
            "db": args.db,
            "trigger_seconds": args.trigger_seconds,
            "starting_offsets": args.starting_offsets,
            "source_deduplication": args.deduplicate_source,
        },
    )
    print_section("SOAL 4A / 4B", "Structured Streaming dari Kafka")
    print_rows(
        [
            ("Run ID", run_id),
            ("Topic", args.topic),
            ("Trigger (detik)", args.trigger_seconds),
            ("Window", "1 menit"),
            ("Watermark", "2 menit"),
            ("Checkpoint", args.checkpoint),
            ("Max offsets per trigger", args.max_offsets_per_trigger),
            ("Source deduplication", args.deduplicate_source),
        ]
    )

    spark = (
        SparkSession.builder.appName("ST153-Structured-Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    query = None
    status = "finished"
    error_message: str | None = None
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.broker)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
            .option("failOnDataLoss", "true")
            .load()
        )
        events = (
            source.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("data"))
            .select("data.*")
            .filter("id IS NOT NULL AND wiki IS NOT NULL AND timestamp IS NOT NULL")
            .withColumn("event_time", F.to_timestamp(F.from_unixtime(F.col("timestamp"))))
        )
        watermarked = events.withWatermark("event_time", "2 minutes")
        if args.deduplicate_source:
            if hasattr(watermarked, "dropDuplicatesWithinWatermark"):
                unique_events = watermarked.dropDuplicatesWithinWatermark(["wiki", "id"])
            else:
                unique_events = watermarked.dropDuplicates(["wiki", "id"])
        else:
            unique_events = watermarked
        edits = unique_events.filter(F.col("type") == "edit")
        aggregate = (
            edits.groupBy(F.window("event_time", "1 minute"), "wiki")
            .agg(
                F.count("*").alias("total_edits"),
                F.sum(F.when(F.col("bot") == True, 1).otherwise(0)).alias("bot_edits"),
            )
            .withColumn(
                "bot_ratio",
                F.when(
                    F.col("total_edits") > 0,
                    F.col("bot_edits") / F.col("total_edits"),
                ).otherwise(F.lit(0.0)),
            )
        )
        query = (
            aggregate.writeStream.queryName("wiki_edit_windows")
            .outputMode("update")
            .option("checkpointLocation", args.checkpoint)
            .foreachBatch(make_writer(args.db, run_id))
            .trigger(processingTime=f"{args.trigger_seconds} seconds")
            .start()
        )
        last_progress_key: tuple[Any, Any] | None = None
        while query.isActive:
            query.awaitTermination(5)
            progress = query.lastProgress
            if progress is None:
                continue
            progress_key = (progress.get("runId"), progress.get("batchId"))
            if progress_key == last_progress_key:
                continue
            last_progress_key = progress_key
            record = {
                "record_type": "batch",
                "run_id": run_id,
                "batchId": progress.get("batchId"),
                "timestamp": progress.get("timestamp"),
                "inputRowsPerSecond": progress.get("inputRowsPerSecond"),
                "processedRowsPerSecond": progress.get("processedRowsPerSecond"),
                "batchDurationMs": (progress.get("durationMs") or {}).get("triggerExecution"),
                "numInputRows": progress.get("numInputRows"),
                "durationMs": progress.get("durationMs") or {},
                "sources": source_offsets(progress),
                "checkpoint": args.checkpoint,
                "trigger_seconds": args.trigger_seconds,
            }
            write_progress(args.progress, record)
            print(f"progress={json.dumps(record, ensure_ascii=False)}", flush=True)
    except KeyboardInterrupt:
        status = "stopped_by_user"
        print("Streaming dihentikan pengguna.", flush=True)
    except Exception as exc:
        status = "failed"
        error_message = str(exc)
        raise
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()
        finish_run(args.db, run_id, status, error_message)
        write_progress(
            args.progress,
            {
                "record_type": "run_stop",
                "run_id": run_id,
                "timestamp": utc_now(),
                "status": status,
                "error": error_message,
                "checkpoint": args.checkpoint,
            },
        )


def main() -> None:
    run(build_parser().parse_args())


if __name__ == "__main__":
    main()
