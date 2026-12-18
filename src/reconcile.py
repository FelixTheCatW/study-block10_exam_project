"""Проверки согласованности §10 → reports/final_report.json."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .checkpoint import now_iso


def check(name: str, expected, actual, ok: bool) -> dict:
    """Запись проверки: check, expected, actual, status."""
    return {"check": name, "expected": expected, "actual": actual, "status": "passed" if ok else "failed"}


def total(df, column: str) -> int:
    """Сумма колонки счётчиков (0 для пустого набора)."""
    return df.agg(F.coalesce(F.sum(column), F.lit(0))).first()[0]


class Reconcile:
    """Три сверки §10: count, сумма метрики, уникальность/измерения."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.paths = {key: Path(value) for key, value in cfg["paths"].items()}

    def checks(self) -> list[dict]:
        """Посчитать три проверки: CLEAN/Silver/Gold и факт→измерения."""
        clean = self.spark.read.parquet(str(self.paths["clean"]))
        silver = self.spark.read.parquet(str(self.paths["silver"]))
        gold = self.paths["gold"]
        daily = self.spark.read.parquet(str(gold / "daily_mart"))
        topic = self.spark.read.parquet(str(gold / "topic_mart"))
        dim_repo = self.spark.read.parquet(str(gold / "dwh" / "dim_repo"))

        clean_ids = clean.select("id").distinct().count()
        silver_rows = silver.count()
        silver_ids = silver.select("id").distinct().count()
        daily_sum = total(daily, "total_events")
        topic_sum = total(topic, "total_events")

        push_sum = total(silver.filter(F.col("type") == "PushEvent"), "payload_size")
        daily_commits = total(daily, "commits_sum")
        topic_commits = total(topic, "commits_sum")

        repos = silver.select("repo_name").distinct().count()
        dims = dim_repo.count()

        return [
            check(
                "count_clean_silver_gold",
                clean_ids,
                {"silver": silver_rows, "daily_mart": daily_sum, "topic_mart": topic_sum},
                clean_ids == silver_rows == daily_sum == topic_sum,
            ),
            check(
                "commits_sum",
                push_sum,
                {"daily_mart": daily_commits, "topic_mart": topic_commits},
                push_sum == daily_commits == topic_commits,
            ),
            check(
                "uniqueness_dims",
                {"distinct_repos_silver": repos, "duplicate_ids": 0},
                {"dim_repo": dims, "duplicate_ids": silver_rows - silver_ids},
                repos == dims and silver_rows == silver_ids,
            ),
        ]

    def run(self) -> dict:
        """Записать reports/final_report.json, вернуть статус и проваленные проверки."""
        checks = self.checks()
        status = "passed" if all(c["status"] == "passed" for c in checks) else "failed"
        report = {"generated_at": now_iso(), "status": status, "checks": checks}
        reports = self.paths["reports"]
        reports.mkdir(parents=True, exist_ok=True)
        (reports / "final_report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return {"status": status, "failed": [c["check"] for c in checks if c["status"] != "passed"]}
