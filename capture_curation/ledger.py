"""Local record of the raw keys `upload` and `demo` wrote, so `cleanup` removes exactly those.

Stored in .local/capture-curation/prefixes/ in the current folder (gitignored).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from .config import normalize_prefix

ROOT = Path(".local") / "capture-curation" / "prefixes"


def _path(prefix: str) -> Path:
    return ROOT / (normalize_prefix(prefix).rstrip("/").replace("/", "__") + ".json")


def load(prefix: str) -> dict | None:
    try:
        return json.loads(_path(prefix).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def add(prefix: str, keys: list[str]) -> None:
    rec = load(prefix) or {"prefix": normalize_prefix(prefix), "uploaded": [],
                           "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    rec["uploaded"] = sorted(set(rec["uploaded"]) | set(keys))
    p = _path(prefix)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(rec, indent=2), encoding="utf-8")


def forget(prefix: str) -> None:
    _path(prefix).unlink(missing_ok=True)
