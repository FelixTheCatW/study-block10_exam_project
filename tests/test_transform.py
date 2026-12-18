"""Тесты transform: CLEAN/REJECTED, checkpoint, NOOP, восстановление после сбоя."""

from __future__ import annotations

import gzip
import hashlib
import json
from datetime import datetime

from src.checkpoint import mark_failed
from src.transform import Transformer, raw_path


def event(**kw):
    """JSON события GH Archive с дефолтными полями."""
    base = {
        "id": "e1",
        "type": "PushEvent",
        "created_at": "2025-01-01T00:10:00Z",
        "actor": {"id": 1, "login": "alice"},
        "repo": {"id": 2, "name": "owner/alpha"},
        "payload": {},
    }
    base.update(kw)
    return json.dumps(base)


def write_raw(raw_dir, name, lines):
    """Записать синтетический raw-файл .json.gz."""
    path = raw_path(raw_dir, name)
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def write_manifest(raw_dir, names):
    """Записать raw_manifest.json с sha256 файлов."""
    files = {
        name: {"sha256": hashlib.sha256(raw_path(raw_dir, name).read_bytes()).hexdigest()} for name in names
    }
    (raw_dir / "raw_manifest.json").write_text(json.dumps({"files": files}), encoding="utf-8")


def make_cfg(tmp_path):
    """Конфиг стадии с путями внутри tmp_path."""
    return {
        "source": {"window": {"start": "2025-01-01", "end": "2025-01-01"}, "hours": [0]},
        "paths": {
            "raw": str(tmp_path / "raw"),
            "clean": str(tmp_path / "clean"),
            "rejected": str(tmp_path / "rejected"),
            "state": str(tmp_path / "state"),
        },
        "allowed_event_types": [
            "PushEvent",
            "WatchEvent",
            "PullRequestEvent",
            "PullRequestReviewEvent",
            "PullRequestReviewCommentEvent",
            "IssuesEvent",
            "IssueCommentEvent",
        ],
        "topics_mapping": {"owner/alpha": "ml"},
    }


LINES = [
    event(id="e1", payload={"size": 3}),
    event(id="e2", type="WatchEvent"),
    event(id="e3", type="BogusEvent"),
    event(id="e4", created_at="2024-12-31T00:00:00Z"),
    event(id="e5", actor=None),
    "{not json",
    event(id="e6", repo={"id": 3, "name": "other/beta"}),  # вне scope: репо не из mapping
]


def prepare(tmp_path):
    """Создать raw-файл, манифест и конфиг."""
    cfg = make_cfg(tmp_path)
    write_raw(tmp_path / "raw", "2025-01-01-0.json.gz", LINES)
    write_manifest(tmp_path / "raw", ["2025-01-01-0.json.gz"])
    return cfg


def test_transform_cleans_and_rejects(tmp_path, spark):
    cfg = prepare(tmp_path)

    result = Transformer(spark, cfg).run()

    assert result == {"files": 1, "rows_clean": 2, "rows_rejected": 4, "status": "done"}
    clean = spark.read.parquet(cfg["paths"]["clean"]).orderBy("id").collect()
    assert [row.id for row in clean] == ["e1", "e2"]
    assert clean[0].payload_size == 3
    assert clean[0].topic == "ml"
    assert clean[0].event_month == "2025-01"
    assert clean[0].event_date.isoformat() == "2025-01-01"
    assert clean[1].payload_size is None
    rejected = {row.reject_reason for row in spark.read.json(cfg["paths"]["rejected"]).collect()}
    assert rejected == {
        "parse_error",
        "invalid_timestamp",
        "unknown_event_type",
        "missing_required_field:actor.login",
    }
    ckpt = json.loads((tmp_path / "state" / "checkpoint.json").read_text(encoding="utf-8"))
    entry = ckpt["files"]["2025-01-01-0.json.gz"]
    assert (entry["status"], entry["rows_clean"], entry["rows_rejected"]) == ("done", 2, 4)


def test_transform_second_run_is_noop(tmp_path, spark):
    cfg = prepare(tmp_path)
    Transformer(spark, cfg).run()

    assert Transformer(spark, cfg).run() == {
        "files": 0,
        "rows_clean": 0,
        "rows_rejected": 0,
        "status": "noop",
    }


def test_transform_reprocesses_failed_file(tmp_path, spark):
    cfg = prepare(tmp_path)
    Transformer(spark, cfg).run()
    mark_failed(tmp_path / "state" / "checkpoint.json", "2025-01-01-0.json.gz")

    assert Transformer(spark, cfg).run()["files"] == 1
    ckpt = json.loads((tmp_path / "state" / "checkpoint.json").read_text(encoding="utf-8"))
    assert ckpt["files"]["2025-01-01-0.json.gz"]["status"] == "done"


EXTRA_LINES = [
    event(
        id="p1",
        type="PullRequestEvent",
        created_at="2025-01-01T09:00:00Z",
        payload={
            "action": "opened",
            "number": 11,
            "pull_request": {"number": 11, "created_at": "2025-01-01T09:00:00Z", "merged": False},
        },
    ),
    event(
        id="p2",
        type="PullRequestReviewEvent",
        created_at="2025-01-01T10:00:00Z",
        payload={
            "action": "created",
            "pull_request": {"number": 11, "created_at": "2025-01-01T09:00:00Z"},
            "review": {"state": "approved"},
        },
    ),
    event(
        id="p3",
        type="PullRequestReviewCommentEvent",
        created_at="2025-01-01T10:30:00Z",
        payload={"pull_request": {"number": 11, "created_at": "2025-01-01T09:00:00Z"}},
    ),
    event(
        id="i1",
        type="IssuesEvent",
        created_at="2025-01-01T11:00:00Z",
        payload={"action": "opened", "issue": {"number": 5, "created_at": "2025-01-01T11:00:00Z"}},
    ),
    event(
        id="i2",
        type="IssueCommentEvent",
        created_at="2025-01-01T12:00:00Z",
        payload={"action": "created", "issue": {"number": 5, "created_at": "2025-01-01T11:00:00Z"}},
    ),
]


def test_transform_extracts_pr_issue_review_fields(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_raw(tmp_path / "raw", "2025-01-01-0.json.gz", EXTRA_LINES)
    write_manifest(tmp_path / "raw", ["2025-01-01-0.json.gz"])

    Transformer(spark, cfg).run()

    rows = {row.id: row for row in spark.read.parquet(cfg["paths"]["clean"]).collect()}
    assert set(rows) == {"p1", "p2", "p3", "i1", "i2"}
    assert (rows["p1"].pr_number, rows["p1"].pr_action, rows["p1"].pr_merged) == (11, "opened", False)
    assert rows["p1"].pr_created_at == datetime(2025, 1, 1, 9)
    assert (rows["p2"].pr_number, rows["p2"].review_state) == (11, "approved")
    assert rows["p3"].pr_number == 11
    assert rows["i1"].issue_number == 5 and rows["i1"].issue_action == "opened"
    assert rows["i2"].issue_number == 5 and rows["i2"].issue_created_at == datetime(2025, 1, 1, 11)
