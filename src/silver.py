"""Silver Parquet §4.4: дедуп по id и партиционирование event_month."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def dedup(df):
    """Убрать дубли id: остаётся запись с самым ранним created_at."""
    window = Window.partitionBy("id").orderBy("created_at")
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def unchanged(spark: SparkSession, path: str, df) -> bool:
    """True, если в Silver на диске уже лежат те же id, что и в df."""
    old = spark.read.parquet(path)
    return (
        old.count() == df.count()
        and df.select("id").distinct().exceptAll(old.select("id").distinct()).isEmpty()
    )


def build_silver(spark: SparkSession, cfg: dict) -> dict:
    """CLEAN → Silver Parquet: дедуп, dynamic overwrite затронутых месяцев, NOOP без изменений."""
    path = cfg["paths"]["silver"]
    df = dedup(spark.read.parquet(cfg["paths"]["clean"]))
    if Path(path).exists() and unchanged(spark, path, df):
        return {"rows": 0, "partitions": 0, "status": "noop"}
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df.write.mode("overwrite").partitionBy(cfg["partition_by"]).parquet(path)
    out = spark.read.parquet(path)
    return {
        "rows": out.count(),
        "partitions": out.select(cfg["partition_by"]).distinct().count(),
        "status": "done",
    }
