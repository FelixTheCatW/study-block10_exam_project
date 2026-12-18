"""Локальный SparkSession для стадий transform/quality."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

if not os.environ.get("HADOOP_HOME"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"


def get_spark() -> SparkSession:
    """Создать локальный SparkSession (12 ядер или SPARK_CORES, без UI)."""
    cores = os.environ.get("SPARK_CORES", "12")
    return (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("gh-archive-etl")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.driver.memory", "8g")
        .getOrCreate()
    )
