"""Small helpers shared by the command-line experiments."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


def utc_now() -> str:
    """Return an ISO-8601 UTC timestamp for an experiment record."""
    return datetime.now(timezone.utc).isoformat()


def ensure_parent(path: str | Path) -> Path:
    """Create the parent directory and return the path as a Path object."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


def write_json(path: str | Path, value: Any) -> Path:
    """Write one readable JSON artifact and return its path."""
    target = ensure_parent(path)
    target.write_text(
        json.dumps(value, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    return target


def print_section(code: str, title: str) -> None:
    """Print a short label that maps console output to a UTS subquestion."""
    print(f"\n[{code}] {title}")


def print_rows(rows: Iterable[tuple[str, Any]]) -> None:
    """Print simple key/value rows without hiding values in a repr dump."""
    for label, value in rows:
        print(f"{label}: {value}")
