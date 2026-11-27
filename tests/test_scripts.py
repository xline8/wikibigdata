import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from compare_decoupling import compare as compare_decoupling
from compare_offsets import compare as compare_offsets
from compare_streaming_recovery import compare as compare_streaming
from producer import parse_sse
from progress_summary import summarize
from spark_metrics import read_stage_shuffle_metrics


class TestPureScriptFunctions(unittest.TestCase):
    def test_parse_sse_supports_multiline_data(self):
        events = list(
            parse_sse(
                [
                    ": keep-alive",
                    "id: 123",
                    "event: message",
                    "data: {",
                    'data: "id": 1}',
                    "",
                ]
            )
        )
        self.assertEqual(events, [("message", "123", '{\n"id": 1}')])

    def test_offset_comparison_reports_partition_delta(self):
        before = {
            "topic": "wiki_recentchange_raw",
            "timestamp_utc": "2026-11-21T10:00:00+00:00",
            "partitions": {"0": {"next_offset": 10}},
        }
        after = {
            "topic": "wiki_recentchange_raw",
            "timestamp_utc": "2026-11-21T10:00:10+00:00",
            "partitions": {"0": {"next_offset": 16}},
        }
        result = compare_offsets(before, after)
        self.assertEqual(result["new_messages"], 6)
        self.assertEqual(result["rate_msg_per_s"], 0.6)

    def test_progress_summary_counts_empty_batches_separately(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "progress.jsonl"
            path.write_text(
                "\n".join(
                    [
                        json.dumps({"record_type": "run_start"}),
                        json.dumps(
                            {
                                "record_type": "batch",
                                "numInputRows": 10,
                                "inputRowsPerSecond": 5,
                                "processedRowsPerSecond": 10,
                                "batchDurationMs": 100,
                            }
                        ),
                        json.dumps(
                            {
                                "record_type": "batch",
                                "numInputRows": 0,
                                "inputRowsPerSecond": 0,
                                "processedRowsPerSecond": 0,
                                "batchDurationMs": 20,
                            }
                        ),
                    ]
                ),
                encoding="utf-8",
            )
            result = summarize(path)
        self.assertEqual(result["total_batches"], 2)
        self.assertEqual(result["batches_with_input"], 1)
        self.assertEqual(result["empty_batches"], 1)

    def test_event_log_shuffle_metrics_are_aggregated(self):
        event = {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 3,
            "Stage Attempt ID": 0,
            "Task End Reason": "Success",
            "Task Metrics": {
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 100,
                    "Local Bytes Read": 20,
                    "Total Records Read": 4,
                },
                "Shuffle Write Metrics": {
                    "Shuffle Bytes Written": 80,
                    "Shuffle Records Written": 2,
                },
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.json"
            path.write_text(json.dumps(event) + "\n", encoding="utf-8")
            result = read_stage_shuffle_metrics([path])
        self.assertEqual(result["3"]["shuffle_read_bytes"], 120)
        self.assertEqual(result["3"]["shuffle_write_bytes"], 80)

    def test_decoupling_comparison_detects_recovery(self):
        before = {
            "captured_at_utc": "2026-11-21T10:00:00+00:00",
            "partitions": {"0": {"committed_next_offset": 10, "backlog": 5, "missing_offsets": 0}},
            "backlog_not_yet_consumed": 5,
            "missing_offsets_before_committed_frontier": 0,
            "unique_events": 10,
            "duplicate_source_keys": 0,
        }
        after = {
            "captured_at_utc": "2026-11-21T10:02:00+00:00",
            "partitions": {"0": {"committed_next_offset": 15, "backlog": 0, "missing_offsets": 0}},
            "backlog_not_yet_consumed": 0,
            "missing_offsets_before_committed_frontier": 0,
            "unique_events": 15,
            "duplicate_source_keys": 0,
        }
        result = compare_decoupling(before, after)
        self.assertTrue(result["interpretation"]["consumer_caught_up"])
        self.assertEqual(result["after_missing_offsets"], 0)

    def test_streaming_comparison_checks_checkpoint_reuse(self):
        before = {
            "captured_at_utc": "2026-11-21T10:00:00+00:00",
            "checkpoint": "Z:/checkpoint",
            "latest_batch_id": 4,
            "sqlite_window_rows": 2,
            "sqlite_total_edits": 10,
            "duplicate_window_keys": 0,
        }
        after = {
            "captured_at_utc": "2026-11-21T10:03:00+00:00",
            "checkpoint": "Z:/checkpoint",
            "latest_batch_id": 7,
            "sqlite_window_rows": 3,
            "sqlite_total_edits": 15,
            "duplicate_window_keys": 0,
        }
        result = compare_streaming(before, after)
        self.assertTrue(result["same_checkpoint"])
        self.assertTrue(result["interpretation"]["batch_id_advanced"])


if __name__ == "__main__":
    unittest.main()
