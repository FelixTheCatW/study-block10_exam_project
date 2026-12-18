"""Общие фикстуры тестов стадий Silver/Gold: CLEAN-Parquet из jsonl."""

from __future__ import annotations

import json
from pathlib import Path

CLEAN_DDL = (
    "id string, type string, created_at timestamp, event_date date, event_hour int, event_month string, "
    "actor_id bigint, actor_login string, repo_id bigint, repo_name string, org_login string, topic string, "
    "payload_size bigint, pr_action string, pr_number bigint, pr_merged boolean, pr_merged_at timestamp, "
    "pr_created_at timestamp, issue_action string, issue_number bigint, issue_created_at timestamp, "
    "release_tag string, review_state string"
)


def clean_row(id, created_at, **kw):
    """Строка CLEAN с дефолтами: PushEvent, repo a/r1 (ml), актор alice."""
    row = {
        "id": id,
        "type": "PushEvent",
        "created_at": created_at,
        "event_date": created_at[:10],
        "event_hour": int(created_at[11:13]),
        "event_month": created_at[:7],
        "actor_id": 1,
        "actor_login": "alice",
        "repo_id": 10,
        "repo_name": "a/r1",
        "org_login": None,
        "topic": "ml",
        "payload_size": None,
        "pr_action": None,
        "pr_number": None,
        "pr_merged": None,
        "pr_merged_at": None,
        "pr_created_at": None,
        "issue_action": None,
        "issue_number": None,
        "issue_created_at": None,
        "release_tag": None,
        "review_state": None,
    }
    row.update(kw)
    return row


def write_clean(spark, path, rows):
    """Записать CLEAN-Parquet из списка строк (через jsonl)."""
    data = Path(path).with_suffix(".json")
    data.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
    spark.read.schema(CLEAN_DDL).json(str(data)).write.mode("overwrite").parquet(str(path))
