"""Read Wikimedia EventStreams and write normalized events to Kafka."""

from __future__ import annotations

import argparse
import json
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, Iterator

import requests
from confluent_kafka import Producer

from common import (
    BROKER,
    MIN_ANON_SALT_LENGTH,
    SSE_URL,
    TOPIC,
    event_key,
    json_bytes,
    normalize,
)
from reporting import print_rows, print_section


@dataclass
class IngestStats:
    source_messages: int = 0
    normalized_messages: int = 0
    kafka_messages_attempted: int = 0
    kafka_messages_acked: int = 0
    kafka_messages_failed: int = 0
    malformed_messages: int = 0
    reconnects: int = 0
    pending_messages: int = 0
    elapsed_s: float = 0.0

    def as_report(self, checkpoint: Path) -> dict[str, object]:
        report = asdict(self)
        report.update(
            {
                "topic": TOPIC,
                "broker": BROKER,
                "checkpoint": str(checkpoint),
                "ack_rate_per_s": round(
                    self.kafka_messages_acked / self.elapsed_s, 2
                )
                if self.elapsed_s
                else 0.0,
            }
        )
        return report


def parse_sse(lines: Iterable[str | bytes]) -> Iterator[tuple[str, str | None, str]]:
    """Yield complete SSE events as ``(type, id, data)`` tuples."""
    data: list[str] = []
    event_id: str | None = None
    event_type = "message"
    for raw_line in lines:
        line = (
            raw_line.decode("utf-8", errors="replace")
            if isinstance(raw_line, bytes)
            else raw_line
        )
        if line == "":
            if data:
                yield event_type, event_id, "\n".join(data)
            data, event_id, event_type = [], None, "message"
        elif line.startswith(":"):
            continue
        elif line.startswith("data:"):
            data.append(line[5:].lstrip(" "))
        elif line.startswith("id:"):
            event_id = line[3:].lstrip(" ")
        elif line.startswith("event:"):
            event_type = line[6:].lstrip(" ")
    if data:
        yield event_type, event_id, "\n".join(data)


def save_cursor(path: Path, cursor: str | None) -> None:
    """Persist an SSE cursor atomically after Kafka acknowledges its batch."""
    if not cursor:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(cursor, encoding="utf-8")
    os.replace(temporary, path)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Wikimedia SSE to Kafka producer")
    parser.add_argument("--minutes", type=float, default=10.0)
    parser.add_argument("--checkpoint", default="results/sse_cursor.txt")
    parser.add_argument("--flush-every", type=int, default=250)
    parser.add_argument("--user-agent", default=os.getenv("WIKI_USER_AGENT", ""))
    return parser


def validate_args(args: argparse.Namespace, salt: str) -> None:
    if args.minutes <= 0:
        raise ValueError("--minutes harus lebih besar dari 0")
    if args.flush_every < 1:
        raise ValueError("--flush-every harus >= 1")
    if not args.user_agent or "change-me@example.org" in args.user_agent:
        raise ValueError("WIKI_USER_AGENT harus memuat kontak yang benar")
    if len(salt) < MIN_ANON_SALT_LENGTH:
        raise ValueError(
            f"ANON_SALT harus memiliki minimal {MIN_ANON_SALT_LENGTH} karakter"
        )


def run(args: argparse.Namespace) -> dict[str, object]:
    salt = os.getenv("ANON_SALT", "")
    validate_args(args, salt)
    checkpoint = Path(args.checkpoint)
    cursor = checkpoint.read_text(encoding="utf-8").strip() if checkpoint.exists() else None
    stats = IngestStats()
    producer = Producer(
        {
            "bootstrap.servers": BROKER,
            "enable.idempotence": True,
            "acks": "all",
            "retries": 1_000_000,
            "linger.ms": 20,
        }
    )

    def delivery_callback(error, _message) -> None:
        if error is None:
            stats.kafka_messages_acked += 1
        else:
            stats.kafka_messages_failed += 1
            print(f"Kafka delivery error: {error}", flush=True)

    started = time.monotonic()
    deadline = started + args.minutes * 60
    backoff = 1
    pending = 0
    try:
        while time.monotonic() < deadline:
            headers = {
                "User-Agent": args.user_agent,
                "Accept": "text/event-stream",
            }
            if cursor:
                headers["Last-Event-ID"] = cursor
            last_acknowledged_event_id = cursor
            try:
                with requests.get(
                    SSE_URL,
                    headers=headers,
                    stream=True,
                    timeout=(15, 90),
                ) as response:
                    response.raise_for_status()
                    backoff = 1
                    for event_type, event_id, raw in parse_sse(
                        response.iter_lines(decode_unicode=True)
                    ):
                        if time.monotonic() >= deadline:
                            break
                        if event_type != "message":
                            continue
                        stats.source_messages += 1
                        try:
                            normalized = normalize(json.loads(raw), salt)
                        except (ValueError, TypeError, KeyError) as error:
                            stats.malformed_messages += 1
                            print(
                                f"Rejected source event: {str(error)[:180]}",
                                flush=True,
                            )
                            continue

                        while True:
                            try:
                                producer.produce(
                                    TOPIC,
                                    key=event_key(normalized).encode("utf-8"),
                                    value=json_bytes(normalized),
                                    on_delivery=delivery_callback,
                                )
                                break
                            except BufferError:
                                producer.poll(0.5)
                        producer.poll(0)
                        stats.normalized_messages += 1
                        stats.kafka_messages_attempted += 1
                        pending += 1
                        last_acknowledged_event_id = (
                            event_id or last_acknowledged_event_id
                        )

                        if pending >= args.flush_every:
                            waiting = producer.flush(timeout=30)
                            if waiting or stats.kafka_messages_failed:
                                raise RuntimeError(
                                    f"Kafka flush incomplete={waiting}; "
                                    f"failed={stats.kafka_messages_failed}"
                                )
                            pending = 0
                            cursor = last_acknowledged_event_id
                            save_cursor(checkpoint, cursor)
                            elapsed = max(time.monotonic() - started, 1.0)
                            print(
                                f"acked={stats.kafka_messages_acked} "
                                f"rate={stats.kafka_messages_acked / elapsed:.1f} msg/s "
                                f"malformed={stats.malformed_messages} "
                                f"elapsed={elapsed:.0f}s",
                                flush=True,
                            )

                waiting = producer.flush(timeout=30)
                if waiting or stats.kafka_messages_failed:
                    raise RuntimeError(
                        f"Kafka flush incomplete={waiting}; "
                        f"failed={stats.kafka_messages_failed}"
                    )
                pending = 0
                cursor = last_acknowledged_event_id
                save_cursor(checkpoint, cursor)
            except (requests.RequestException, RuntimeError) as error:
                stats.reconnects += 1
                print(f"SSE/Kafka reconnect in {backoff}s: {error}", flush=True)
                time.sleep(backoff)
                backoff = min(backoff * 2, 30)
    except KeyboardInterrupt:
        print("Producer dihentikan pengguna; Kafka buffer akan di-flush.", flush=True)
    finally:
        try:
            pending = producer.flush(timeout=30)
        except Exception as error:
            print(f"Final Kafka flush gagal: {error}", flush=True)
            pending = 0
        stats.pending_messages = pending
        stats.elapsed_s = round(max(time.monotonic() - started, 0.0), 2)

    report = stats.as_report(checkpoint)
    print_section("SOAL 1B", "Producer Wikimedia ke Kafka")
    print_rows(
        [
            ("Topic", TOPIC),
            ("Pesan dari SSE", stats.source_messages),
            ("Pesan lolos normalisasi", stats.normalized_messages),
            ("Pesan mendapat ACK Kafka", stats.kafka_messages_acked),
            ("Pesan gagal", stats.kafka_messages_failed),
            ("Malformed/unsupported", stats.malformed_messages),
            ("Reconnect", stats.reconnects),
            ("Durasi (detik)", stats.elapsed_s),
            ("Rate ACK (msg/s)", report["ack_rate_per_s"]),
            ("Cursor", checkpoint),
        ]
    )
    print(json.dumps(report, ensure_ascii=False))
    return report


def main() -> None:
    args = build_parser().parse_args()
    try:
        run(args)
    except ValueError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
