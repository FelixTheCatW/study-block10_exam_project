"""Checkpoint стадии transform: статусы raw-файлов в state/checkpoint.json."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path


def now_iso() -> str:
    """Текущее время UTC в ISO-8601."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_checkpoint(path: Path) -> dict:
    """Прочитать checkpoint; если файла нет — пустой."""
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"files": {}}


def save_checkpoint(path: Path, checkpoint: dict) -> None:
    """Записать checkpoint на диск."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(checkpoint, ensure_ascii=False, indent=2), encoding="utf-8")


def pending(names: list[str], checkpoint: dict, manifest: dict) -> list[str]:
    """Имена файлов, ещё не обработанных с текущим sha256."""
    done = checkpoint["files"]
    return [
        name
        for name in names
        if not (
            name in done
            and done[name]["status"] == "done"
            and done[name]["sha256"] == manifest[name]["sha256"]
        )
    ]


def mark_failed(path: Path, name: str) -> None:
    """Симуляция сбоя: пометить файл failed, чтобы он обработался заново."""
    checkpoint = load_checkpoint(path)
    checkpoint["files"][name] = {
        "sha256": "",
        "status": "failed",
        "rows_clean": 0,
        "rows_rejected": 0,
        "processed_at": now_iso(),
    }
    save_checkpoint(path, checkpoint)
