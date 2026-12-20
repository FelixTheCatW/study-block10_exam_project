"""Тесты DWH и Gold-витрин: формулы и колонки §4.5/§6 на мини-наборе событий."""

from __future__ import annotations

from datetime import date, datetime

from helpers import clean_row, write_clean

from src.dwh import Dwh
from src.marts import Marts, sql_queries
from src.silver import build_silver

ROWS = [
    clean_row("e1", "2025-01-01 10:00:00", payload_size=3),
    clean_row("e2", "2025-01-01 11:00:00", payload_size=5),
    clean_row(
        "e3",
        "2025-01-01 12:00:00",
        type="PullRequestEvent",
        actor_id=2,
        actor_login="bob",
        pr_action="opened",
        pr_number=7,
        pr_merged=False,
    ),
    clean_row(
        "e4",
        "2025-01-02 09:00:00",
        type="PullRequestEvent",
        actor_id=2,
        actor_login="bob",
        pr_action="closed",
        pr_number=7,
        pr_merged=True,
        pr_merged_at="2025-01-03 09:00:00",
    ),
    clean_row(
        "e5",
        "2025-01-02 10:00:00",
        type="WatchEvent",
        actor_id=3,
        actor_login="carol",
        repo_id=20,
        repo_name="b/r2",
        topic="diffusion",
    ),
    clean_row(
        "e6",
        "2025-01-02 11:00:00",
        type="IssuesEvent",
        actor_id=3,
        actor_login="carol",
        repo_id=20,
        repo_name="b/r2",
        topic="diffusion",
        issue_action="opened",
    ),
    clean_row(
        "e7",
        "2025-02-01 00:00:00",
        type="ForkEvent",
        actor_id=4,
        actor_login="dave",
    ),
    clean_row(
        "e9",
        "2025-01-02 12:00:00",
        type="WatchEvent",
        actor_id=5,
        actor_login="dependabot[bot]",
        repo_id=20,
        repo_name="b/r2",
        topic="diffusion",
    ),
]


def prepare(tmp_path, spark):
    """Собрать CLEAN → Silver → DWH + 5 витрин; вернуть конфиг с путями."""
    cfg = {
        "paths": {
            "clean": str(tmp_path / "clean"),
            "silver": str(tmp_path / "silver"),
            "gold": str(tmp_path / "gold"),
        },
        "partition_by": "event_month",
    }
    write_clean(spark, cfg["paths"]["clean"], ROWS)
    build_silver(spark, cfg)
    Dwh(spark, cfg).run()
    Marts(spark, cfg).run()
    return cfg


def read(spark, cfg, *parts):
    """Прочитать таблицу Gold как список словарей."""
    return [row.asDict() for row in spark.read.parquet("/".join([cfg["paths"]["gold"], *parts])).collect()]


def keyed(rows, *keys):
    """Индекс словарей по ключевым колонкам."""
    return {tuple(row[k] for k in keys): row for row in rows}


def test_dwh_tables(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    dwh = {
        name: read(spark, cfg, "dwh", name)
        for name in ("fact_events", "dim_event_type", "dim_repo", "dim_actor", "dim_date", "dim_topic")
    }

    assert len(dwh["fact_events"]) == 8
    assert keyed(dwh["dim_event_type"], "type")[("PushEvent",)]["category"] == "push"
    assert keyed(dwh["dim_event_type"], "type")[("IssuesEvent",)]["category"] == "issue"
    assert len(dwh["dim_event_type"]) == 5
    assert keyed(dwh["dim_repo"], "repo_name")[("b/r2",)]["topic"] == "diffusion"
    assert len(dwh["dim_repo"]) == 2
    assert keyed(dwh["dim_actor"], "actor_login")[("dependabot[bot]",)]["is_bot"] is True
    assert keyed(dwh["dim_actor"], "actor_login")[("alice",)]["is_bot"] is False
    assert len(dwh["dim_actor"]) == 5
    assert len(dwh["dim_date"]) == 8
    assert len(dwh["dim_topic"]) == 2


def test_daily_and_topic_marts(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    daily = keyed(read(spark, cfg, "daily_mart"), "event_date", "topic")
    assert daily[(date(2025, 1, 1), "ml")] == {
        "event_date": date(2025, 1, 1),
        "topic": "ml",
        "total_events": 3,
        "push_events": 2,
        "pr_events": 1,
        "issue_events": 0,
        "watch_events": 0,
        "fork_events": 0,
        "distinct_repos": 1,
        "distinct_actors": 2,
        "commits_sum": 8,
    }
    assert daily[(date(2025, 1, 2), "diffusion")]["watch_events"] == 2
    assert daily[(date(2025, 1, 2), "diffusion")]["issue_events"] == 1
    assert daily[(date(2025, 2, 1), "ml")]["fork_events"] == 1
    assert sum(row["total_events"] for row in daily.values()) == 8

    topic = keyed(read(spark, cfg, "topic_mart"), "event_date", "topic")
    assert topic[(date(2025, 1, 2), "diffusion")]["topic_share"] == 0.75
    assert topic[(date(2025, 1, 2), "ml")]["topic_share"] == 0.25
    assert topic[(date(2025, 1, 2), "diffusion")]["top_repo"] == "b/r2"
    assert topic[(date(2025, 1, 1), "ml")]["commits_sum"] == 8
    assert topic[(date(2025, 2, 1), "ml")]["commits_sum"] == 0
    assert sum(row["total_events"] for row in topic.values()) == 8


def test_repo_actor_and_pr_marts(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    repo = keyed(read(spark, cfg, "repo_mart"), "repo_name", "event_date")
    first = repo[("a/r1", date(2025, 1, 1))]
    assert (first["total_events"], first["pr_opened"], first["pr_merged"]) == (3, 1, 0)
    assert first["noise_ratio"] == 0.666667
    assert first["discussion_ratio"] == 0.0
    assert first["merge_rate"] == 0.0
    assert first["avg_commit_size"] == 4.0
    assert first["topic"] == "ml"
    closed = repo[("a/r1", date(2025, 1, 2))]
    assert (closed["pr_opened"], closed["pr_merged"], closed["merge_rate"]) == (0, 1, None)
    assert repo[("b/r2", date(2025, 1, 2))]["discussion_ratio"] == 0.333333
    assert repo[("b/r2", date(2025, 1, 2))]["topic"] == "diffusion"

    assert "/*+ BROADCAST(dr) */" in sql_queries()["repo_mart"]
    plan = spark.sql(sql_queries()["repo_mart"])
    plan.collect()
    assert "BroadcastHashJoin" in plan._jdf.queryExecution().executedPlan().toString()

    actor = keyed(read(spark, cfg, "actor_mart"), "actor_login", "topic")
    assert actor[("alice", "ml")]["rank_in_topic"] == 1
    assert actor[("bob", "ml")]["rank_in_topic"] == 1
    assert actor[("dave", "ml")]["rank_in_topic"] == 3
    assert actor[("carol", "diffusion")]["total_events"] == 2
    assert actor[("dependabot[bot]", "diffusion")]["rank_in_topic"] == 2

    pr = read(spark, cfg, "pr_mart")
    assert len(pr) == 1
    assert pr[0] == {
        "repo_name": "a/r1",
        "pr_number": 7,
        "topic": "ml",
        "opened_at": datetime(2025, 1, 1, 12, 0),
        "merged_at": datetime(2025, 1, 3, 9, 0),
        "merged": True,
        "merge_days": 2,
    }
