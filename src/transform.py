"""Transform: RAW JSON → CLEAN (Parquet) и REJECTED (JSONL) по §4.2 спеки."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

from .checkpoint import load_checkpoint, now_iso, pending, save_checkpoint

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField("created_at", StringType()),
        StructField("actor", StructType([StructField("id", LongType()), StructField("login", StringType())])),
        StructField("repo", StructType([StructField("id", LongType()), StructField("name", StringType())])),
        StructField("org", StructType([StructField("login", StringType())])),
        StructField(
            "payload",
            StructType(
                [
                    StructField("size", LongType()),
                    StructField("action", StringType()),
                    StructField("number", LongType()),
                    StructField(
                        "pull_request",
                        StructType(
                            [
                                StructField("number", LongType()),
                                StructField("created_at", StringType()),
                                StructField("merged", BooleanType()),
                                StructField("merged_at", StringType()),
                            ]
                        ),
                    ),
                    StructField(
                        "issue",
                        StructType(
                            [StructField("number", LongType()), StructField("created_at", StringType())]
                        ),
                    ),
                    StructField("review", StructType([StructField("state", StringType())])),
                    StructField("release", StructType([StructField("tag_name", StringType())])),
                ]
            ),
        ),
        StructField("_corrupt", StringType()),
    ]
)


def window_files(cfg: dict) -> list[str]:
    """Имена часовых файлов окна в формате манифеста (2025-01-01-0.json.gz, ...)."""
    start = date.fromisoformat(cfg["source"]["window"]["start"])
    end = date.fromisoformat(cfg["source"]["window"]["end"])
    hours = cfg["source"]["hours"] or range(24)
    names: list[str] = []
    day = start
    while day <= end:
        names += [f"{day.isoformat()}-{hour}.json.gz" for hour in hours]
        day += timedelta(days=1)
    return names


def raw_path(raw_dir: Path, name: str) -> Path:
    """Путь raw-файла по имени из манифеста: 2025-01-01-0.json.gz → raw/2025-01-01/0.json.gz."""
    day, hour = name[: -len(".json.gz")].rsplit("-", 1)
    return raw_dir / day / f"{hour}.json.gz"


def file_key(path: str) -> str:
    """Имя raw-файла из пути Spark: .../2025-01-01/0.json.gz → 2025-01-01-0.json.gz."""
    parts = path.replace("\\", "/").split("/")
    return f"{parts[-2]}-{parts[-1]}"


def _first_reason(rules: list[tuple]) -> object:
    """Первое сработавшее условие из [(условие, причина)]."""
    expr = F.lit(None).cast("string")
    for condition, reason in reversed(rules):
        expr = F.when(condition, F.lit(reason)).otherwise(expr)
    return expr


def reject_expr(cfg: dict):
    """Колонка reject_reason по правилам §4.2: null — событие чистое."""
    start = datetime.fromisoformat(cfg["source"]["window"]["start"]) - timedelta(hours=1)
    end = datetime.fromisoformat(cfg["source"]["window"]["end"]) + timedelta(days=1, hours=1)
    ts = F.to_timestamp("created_at", TS_FORMAT)
    out_of_window = ts.isNull() | (ts < F.lit(start)) | (ts > F.lit(end))
    rules = [
        (F.col("_corrupt").isNotNull(), "parse_error"),
        (F.col("id").isNull(), "missing_required_field:id"),
        (F.col("type").isNull(), "missing_required_field:type"),
        (F.col("created_at").isNull(), "missing_required_field:created_at"),
        (F.col("repo.name").isNull(), "missing_required_field:repo.name"),
        (F.col("actor.login").isNull(), "missing_required_field:actor.login"),
        (out_of_window, "invalid_timestamp"),
        (~F.col("type").isin(cfg["allowed_event_types"]), "unknown_event_type"),
    ]
    return _first_reason(rules)


def clean_frame(df, cfg: dict):
    """CLEAN: mapped-события без ошибок с производными полями схемы Silver."""
    ts = F.to_timestamp("created_at", TS_FORMAT)
    topics = F.create_map(
        *[
            x
            for repo, topic in cfg["topics_mapping"].items()
            for x in (F.lit(repo.strip().lower()), F.lit(topic))
        ]
    )
    repo = F.lower(F.trim(F.col("repo.name")))
    pr = F.col("type") == "PullRequestEvent"
    pr_any = F.col("type").isin(
        ["PullRequestEvent", "PullRequestReviewEvent", "PullRequestReviewCommentEvent"]
    )
    issue = F.col("type").isin(["IssuesEvent", "IssueCommentEvent"])
    return df.filter(F.col("_reason").isNull()).select(
        F.col("id"),
        F.col("type"),
        ts.alias("created_at"),
        F.to_date(ts).alias("event_date"),
        F.hour(ts).alias("event_hour"),
        F.date_format(ts, "yyyy-MM").alias("event_month"),
        F.col("actor.id").alias("actor_id"),
        F.trim(F.col("actor.login")).alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.trim(F.col("repo.name")).alias("repo_name"),
        F.col("org.login").alias("org_login"),
        topics[repo].alias("topic"),
        F.when(F.col("type") == "PushEvent", F.col("payload.size")).alias("payload_size"),
        F.when(pr, F.col("payload.action")).alias("pr_action"),
        F.when(pr_any, F.coalesce(F.col("payload.number"), F.col("payload.pull_request.number"))).alias(
            "pr_number"
        ),
        F.when(pr, F.col("payload.pull_request.merged")).alias("pr_merged"),
        F.when(pr, F.to_timestamp(F.col("payload.pull_request.merged_at"), TS_FORMAT)).alias("pr_merged_at"),
        F.when(pr_any, F.to_timestamp(F.col("payload.pull_request.created_at"), TS_FORMAT)).alias(
            "pr_created_at"
        ),
        F.when(F.col("type") == "IssuesEvent", F.col("payload.action")).alias("issue_action"),
        F.when(issue, F.col("payload.issue.number")).alias("issue_number"),
        F.when(issue, F.to_timestamp(F.col("payload.issue.created_at"), TS_FORMAT)).alias("issue_created_at"),
        F.when(F.col("type") == "ReleaseEvent", F.col("payload.release.tag_name")).alias("release_tag"),
        F.when(F.col("type") == "PullRequestReviewEvent", F.col("payload.review.state")).alias(
            "review_state"
        ),
        F.col("_file"),
    )


def rejected_frame(df):
    """REJECTED: отклонённые события с причиной."""
    return df.filter(F.col("_reason").isNotNull()).select(
        F.col("id"),
        F.col("type"),
        F.col("created_at"),
        F.col("repo.name").alias("repo_name"),
        F.col("actor.login").alias("actor_login"),
        F.col("_reason").alias("reject_reason"),
        F.col("_corrupt").alias("raw"),
        F.col("_file"),
    )


class Transformer:
    """Один проход по raw-файлам окна: CLEAN/REJECTED + checkpoint."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.raw = Path(cfg["paths"]["raw"])
        self.clean = cfg["paths"]["clean"]
        self.rejected = cfg["paths"]["rejected"]
        self.checkpoint_path = Path(cfg["paths"]["state"]) / "checkpoint.json"

    def run(self) -> dict:
        """Обработать необработанные raw-файлы окна; вернуть счётчики."""
        checkpoint = load_checkpoint(self.checkpoint_path)
        manifest = json.loads((self.raw / "raw_manifest.json").read_text(encoding="utf-8"))["files"]
        names = pending([name for name in window_files(self.cfg) if name in manifest], checkpoint, manifest)
        if not names:
            return {"files": 0, "rows_clean": 0, "rows_rejected": 0, "status": "noop"}

        paths = [str(raw_path(self.raw, name)) for name in names]
        df = (
            self.spark.read.schema(SCHEMA)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt")
            .json(paths)
        )
        targets = [repo.strip().lower() for repo in self.cfg["topics_mapping"]]
        df = df.filter(
            F.col("_corrupt").isNotNull()
            | F.col("repo.name").isNull()
            | F.lower(F.trim(F.col("repo.name"))).isin(targets)
        )
        df = df.withColumn("_file", F.input_file_name()).withColumn("_reason", reject_expr(self.cfg))
        df = df.persist()
        df.count()  # прогрев кеша: иначе запись clean перечитает raw
        clean = clean_frame(df, self.cfg)
        rejected = rejected_frame(df)

        clean.drop("_file").repartition(16, "event_date").write.mode("append").parquet(self.clean)
        rejected.coalesce(1).write.mode("append").json(self.rejected)

        clean_counts = {
            file_key(row["_file"]): row["count"] for row in clean.groupBy("_file").count().collect()
        }
        rejected_counts = {
            file_key(row["_file"]): row["count"] for row in rejected.groupBy("_file").count().collect()
        }
        for name in names:
            checkpoint["files"][name] = {
                "sha256": manifest[name]["sha256"],
                "status": "done",
                "rows_clean": clean_counts.get(name, 0),
                "rows_rejected": rejected_counts.get(name, 0),
                "processed_at": now_iso(),
            }
        save_checkpoint(self.checkpoint_path, checkpoint)
        df.unpersist()
        return {
            "files": len(names),
            "rows_clean": sum(clean_counts.values()),
            "rows_rejected": sum(rejected_counts.values()),
            "status": "done",
        }
