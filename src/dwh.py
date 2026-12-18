"""DWH §6: fact_events и dim_*-таблицы в data/gold/dwh."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CATEGORY = {
    "PushEvent": "push",
    "WatchEvent": "watch",
    "ForkEvent": "fork",
    "ReleaseEvent": "release",
    "PullRequestEvent": "pr",
    "PullRequestReviewEvent": "pr",
    "PullRequestReviewCommentEvent": "pr",
    "IssuesEvent": "issue",
    "IssueCommentEvent": "issue",
}


def category_expr():
    """Колонка категории типа события: push/pr/issue/watch/fork/release/other."""
    expr = F.lit("other")
    for event_type, category in CATEGORY.items():
        expr = F.when(F.col("type") == event_type, F.lit(category)).otherwise(expr)
    return expr


class Dwh:
    """Строит fact_events и пять dim-таблиц из Silver."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.silver = cfg["paths"]["silver"]
        self.out = Path(cfg["paths"]["gold"]) / "dwh"

    def tables(self) -> dict:
        """Таблицы DWH: fact_events + dim_event_type/repo/actor/date/topic."""
        s = self.spark.read.parquet(self.silver)
        return {
            "fact_events": s,
            "dim_event_type": s.select("type").distinct().withColumn("category", category_expr()),
            "dim_repo": s.select("repo_id", "repo_name", "topic").distinct(),
            "dim_actor": s.select("actor_id", "actor_login")
            .distinct()
            .withColumn("is_bot", F.col("actor_login").rlike(r"(?i)(\[bot\]|-bot$)")),
            "dim_date": s.select("event_date", F.col("event_hour").alias("hour"))
            .distinct()
            .withColumn("day_of_week", F.dayofweek("event_date"))
            .withColumn("month", F.month("event_date")),
            "dim_topic": s.select("topic").distinct(),
        }

    def run(self) -> dict:
        """Записать таблицы Parquet и вернуть число строк каждой."""
        counts = {}
        for name, df in self.tables().items():
            df.write.mode("overwrite").parquet(str(self.out / name))
            counts[name] = df.count()
        return counts
