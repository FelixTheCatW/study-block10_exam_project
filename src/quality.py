"""Quality Gate §4.3: правила качества CLEAN/REJECTED → quality_log.json + alerts.json."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .checkpoint import now_iso

REJECTED_SCHEMA = StructType([StructField("reject_reason", StringType())])


def rule(name: str, value, threshold, ok: bool, severity: str) -> dict:
    """Запись правила журнала: PASS или severity при нарушении."""
    return {"rule": name, "value": value, "threshold": threshold, "status": "PASS" if ok else severity}


class QualityGate:
    """Шесть правил §4.3 над CLEAN и REJECTED."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.paths = {key: Path(value) for key, value in cfg["paths"].items()}
        self.th = cfg["quality_thresholds"]

    def run(self) -> dict:
        """Посчитать правила, записать quality_log.json и alerts.json."""
        clean = self.spark.read.parquet(str(self.paths["clean"]))
        rejected = self.spark.read.schema(REJECTED_SCHEMA).json(str(self.paths["rejected"]))
        a = clean.agg(
            F.count("*").alias("clean"),
            F.count_distinct("id").alias("ids"),
            F.sum(F.col("repo_name").isNull().cast("int")).alias("null_repo"),
            F.sum(F.col("actor_login").isNull().cast("int")).alias("null_actor"),
            F.sum(F.col("created_at").isNull().cast("int")).alias("null_ts"),
            F.sum((F.col("payload_size") < 0).cast("int")).alias("neg_size"),
            F.sum((F.col("payload_size") > 1000).cast("int")).alias("large_size"),
            F.count("payload_size").alias("size_rows"),
            F.min("created_at").alias("min_ts"),
            F.max("created_at").alias("max_ts"),
        ).first()
        rejected_count = rejected.count()

        ratio = rejected_count / ((a["clean"] + rejected_count) or 1)
        null_ratio = (a["null_repo"] + a["null_actor"] + a["null_ts"]) / (3 * a["clean"] or 1)
        large_ratio = a["large_size"] / (a["size_rows"] or 1)
        start = datetime.fromisoformat(self.cfg["source"]["window"]["start"]) - timedelta(hours=1)
        end = datetime.fromisoformat(self.cfg["source"]["window"]["end"]) + timedelta(days=1, hours=1)
        in_window = bool(a["min_ts"]) and a["min_ts"] >= start and a["max_ts"] <= end

        checks = [
            rule(
                "rejected_ratio",
                round(ratio, 6),
                self.th["max_rejected_ratio"],
                ratio <= self.th["max_rejected_ratio"],
                "FAIL",
            ),
            rule("duplicate_ids", a["clean"] - a["ids"], 0, a["clean"] == a["ids"], "WARN"),
            rule(
                "null_ratio_required",
                round(null_ratio, 6),
                self.th["max_null_ratio_required"],
                null_ratio <= self.th["max_null_ratio_required"],
                "WARN",
            ),
            rule(
                "payload_size_sane",
                {"negative": a["neg_size"], "large_ratio": round(large_ratio, 6)},
                {"negative": 0, "max_large_ratio": self.th["max_large_payload_ratio"]},
                a["neg_size"] == 0 and large_ratio <= self.th["max_large_payload_ratio"],
                "WARN",
            ),
            rule("clean_not_empty", a["clean"], "> 0", a["clean"] > 0, "FAIL"),
            rule(
                "time_window",
                {"min": str(a["min_ts"]), "max": str(a["max_ts"])},
                {"start": str(start), "end": str(end)},
                in_window,
                "WARN",
            ),
        ]
        status = "FAIL" if any(c["status"] == "FAIL" for c in checks) else "PASS"
        alerts = [c for c in checks if c["status"] != "PASS"]

        reports = self.paths["reports"]
        reports.mkdir(parents=True, exist_ok=True)
        log = {"generated_at": now_iso(), "status": status, "rules": checks}
        (reports / "quality_log.json").write_text(
            json.dumps(log, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        (reports / "alerts.json").write_text(
            json.dumps(alerts, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return {"status": status, "clean": a["clean"], "rejected": rejected_count}
