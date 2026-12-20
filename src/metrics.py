"""KPI §8: 4 карточки руководителя и signature-метрики → metrics_dictionary.json, baseline_kpi.json."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .checkpoint import now_iso

PR_TYPES = ("PullRequestEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent")
ENGAGEMENT_TYPES = ["PullRequestEvent", "IssuesEvent", "IssueCommentEvent", "PullRequestReviewEvent"]
DISCUSSION_TYPES = ["IssuesEvent", "IssueCommentEvent", "PullRequestReviewEvent"]

METRICS_DICTIONARY = [
    {
        "name": "development_pulse",
        "kpi": True,
        "formula": "sum(payload_size WHERE type='PushEvent') / count(distinct event_date)",
        "unit": "commits/day",
        "source": "silver",
        "caveat": "payload_size = payload.size PushEvent (число коммитов)",
    },
    {
        "name": "community_engagement",
        "kpi": True,
        "formula": "count(type IN ('PullRequestEvent','IssuesEvent','IssueCommentEvent','PullRequestReviewEvent')) / count(*)",
        "unit": "share",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "contributor_breadth",
        "kpi": True,
        "formula": "count(distinct actor_login) / (count(*) / 1000)",
        "unit": "actors per 1000 events",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "topic_momentum",
        "kpi": True,
        "formula": "(events_day_N - events_day_N-1) / events_day_N-1 по темам",
        "unit": "share",
        "source": "silver",
        "caveat": "DoD вместо WoW (D5); последний день 2025-02-04 неполный (нет часов 15-23)",
    },
    {
        "name": "noise_ratio",
        "formula": "count(PushEvent) / count(*)",
        "unit": "share",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "discussion_ratio",
        "formula": "count(IssuesEvent + IssueCommentEvent + PullRequestReviewEvent) / count(*)",
        "unit": "share",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "pr_merge_rate",
        "formula": "count(PullRequestEvent closed & pr_merged) / count(PullRequestEvent opened)",
        "unit": "share",
        "source": "silver",
        "caveat": "null при нуле opened",
    },
    {
        "name": "pr_merge_velocity",
        "formula": "percentile_approx(merge_days, 0.5)",
        "unit": "days",
        "source": "pr_mart",
        "caveat": "merge_days = datediff(merged_at, opened_at); PR без opened в окне не входят",
    },
    {
        "name": "commit_size",
        "formula": "avg(payload_size WHERE type='PushEvent')",
        "unit": "commits per push",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "star_velocity",
        "formula": "count(WatchEvent) / count(distinct event_date)",
        "unit": "stars/day",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "fork_to_pr_conversion",
        "formula": "count(PullRequestEvent opened) / count(ForkEvent)",
        "unit": "share",
        "source": "silver",
        "caveat": "null при нуле forks; приближение",
    },
    {
        "name": "activity_concentration",
        "formula": "sum(events top-10 actors) / count(*)",
        "unit": "share",
        "source": "silver",
        "caveat": None,
    },
    {
        "name": "release_cadence",
        "formula": "count(ReleaseEvent) по event_month",
        "unit": "releases/month",
        "source": "silver",
        "caveat": "месяц 2025-02 неполный (1-4 число)",
    },
]


def ratio(part: int, whole: int):
    """Доля part/whole; null при whole = 0."""
    return None if not whole else round(part / whole, 6)


def topic_momentum(rows) -> dict:
    """DoD-изменение событий по темам: (последний день − предыдущий) / предыдущий."""
    by_day: dict = {}
    for row in rows:
        by_day.setdefault(row["event_date"], {})[row["topic"]] = row["count"]
    days = sorted(by_day)
    if len(days) < 2:
        return {}
    last, prev = by_day[days[-1]], by_day[days[-2]]
    return {
        topic: ratio(last.get(topic, 0) - prev.get(topic, 0), prev.get(topic, 0))
        for topic in sorted(set(last) | set(prev))
    }


def skew_by_type(rows) -> dict:
    """Замер перекоса по type: доли, max/min и отношение максимума к среднему."""
    rows = [row for row in rows if row["count"]]
    total = sum(row["count"] for row in rows)
    top, low = rows[0], rows[-1]
    return {
        "total_events": total,
        "types": len(rows),
        "top_type": top["type"],
        "top_events": top["count"],
        "top_share": round(top["count"] / total, 6),
        "min_type": low["type"],
        "min_events": low["count"],
        "max_to_min": round(top["count"] / low["count"], 4) if low["count"] else None,
        "max_to_avg": round(top["count"] / (total / len(rows)), 4) if total else None,
        "distribution": [
            {"type": row["type"], "events": row["count"], "share": round(row["count"] / total, 6)}
            for row in rows
        ],
    }


class Metrics:
    """KPI §8.1 и signature-метрики §8.2 по Silver и pr_mart."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.paths = {key: Path(value) for key, value in cfg["paths"].items()}

    def compute(self) -> tuple[dict, dict]:
        """Посчитать KPI и signature-метрики; вернуть (kpi, signature)."""
        s = self.spark.read.parquet(str(self.paths["silver"]))
        days = s.select("event_date").distinct().count()
        a = s.agg(
            F.count("*").alias("events"),
            F.count_distinct("actor_login").alias("actors"),
            F.sum(F.when(F.col("type") == "PushEvent", 1).otherwise(0)).alias("push_events"),
            F.coalesce(F.sum(F.when(F.col("type") == "PushEvent", F.col("payload_size"))), F.lit(0)).alias(
                "commits"
            ),
            F.avg(F.when(F.col("type") == "PushEvent", F.col("payload_size"))).alias("commit_size"),
            F.sum(F.when(F.col("type").isin(ENGAGEMENT_TYPES), 1).otherwise(0)).alias("engagement"),
            F.sum(F.when(F.col("type").isin(DISCUSSION_TYPES), 1).otherwise(0)).alias("discussion"),
            F.sum(F.when(F.col("type") == "WatchEvent", 1).otherwise(0)).alias("watch"),
            F.sum(F.when(F.col("type") == "ForkEvent", 1).otherwise(0)).alias("fork"),
            F.sum(
                F.when((F.col("type") == "PullRequestEvent") & (F.col("pr_action") == "opened"), 1).otherwise(
                    0
                )
            ).alias("pr_opened"),
            F.sum(
                F.when(
                    (F.col("type") == "PullRequestEvent")
                    & (F.col("pr_action") == "closed")
                    & F.col("pr_merged"),
                    1,
                ).otherwise(0)
            ).alias("pr_merged"),
        ).first()
        top10 = (
            s.groupBy("actor_login").count().orderBy(F.desc("count")).limit(10).agg(F.sum("count")).first()[0]
            or 0
        )
        velocity = (
            self.spark.read.parquet(str(self.paths["gold"] / "pr_mart"))
            .agg(F.percentile_approx("merge_days", 0.5))
            .first()[0]
        )
        releases = {
            row["event_month"]: row["count"]
            for row in s.filter(F.col("type") == "ReleaseEvent").groupBy("event_month").count().collect()
        }
        momentum = topic_momentum(s.groupBy("event_date", "topic").count().collect())

        kpi = {
            "development_pulse": round(a["commits"] / days, 4),
            "community_engagement": ratio(a["engagement"], a["events"]),
            "contributor_breadth": round(a["actors"] / (a["events"] / 1000), 4),
            "topic_momentum": momentum,
        }
        signature = {
            "noise_ratio": ratio(a["push_events"], a["events"]),
            "discussion_ratio": ratio(a["discussion"], a["events"]),
            "pr_merge_rate": ratio(a["pr_merged"], a["pr_opened"]),
            "pr_merge_velocity_median_days": None if velocity is None else float(velocity),
            "commit_size_avg": None if a["commit_size"] is None else round(a["commit_size"], 3),
            "star_velocity_per_day": round(a["watch"] / days, 4),
            "fork_to_pr_conversion": ratio(a["pr_opened"], a["fork"]),
            "activity_concentration_top10": ratio(top10, a["events"]),
            "release_cadence_per_month": releases,
        }
        return kpi, signature

    def run(self) -> dict:
        """Посчитать метрики, записать metrics_dictionary.json и baseline_kpi.json."""
        kpi, signature = self.compute()
        reports = self.paths["reports"]
        reports.mkdir(parents=True, exist_ok=True)
        (reports / "metrics_dictionary.json").write_text(
            json.dumps(METRICS_DICTIONARY, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        baseline = {
            "generated_at": now_iso(),
            "window": self.cfg["source"]["window"],
            "kpi": kpi,
            "signature": signature,
        }
        (reports / "baseline_kpi.json").write_text(
            json.dumps(baseline, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        rows = (
            self.spark.read.parquet(str(self.paths["silver"]))
            .groupBy("type")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
        skew = skew_by_type(rows)
        (reports / "skew_by_type.json").write_text(
            json.dumps(skew, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return {
            "development_pulse": kpi["development_pulse"],
            "community_engagement": kpi["community_engagement"],
            "contributor_breadth": kpi["contributor_breadth"],
            "topic_momentum": kpi["topic_momentum"],
            "skew_top_type": skew["top_type"],
            "skew_max_to_avg": skew["max_to_avg"],
        }
