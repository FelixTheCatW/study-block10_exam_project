"""Локальный SparkSession для стадий transform/quality."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

if not os.environ.get("HADOOP_HOME"):
    os.environ["HADOOP_HOME"] = r"C:\hadoop"

# JVM берёт java.library.path из PATH: без bin Hadoop на Windows падает UnsatisfiedLinkError (access0).
_hadoop_bin = str(Path(os.environ["HADOOP_HOME"]) / "bin")
if _hadoop_bin.lower() not in os.environ.get("PATH", "").lower():
    os.environ["PATH"] = _hadoop_bin + os.pathsep + os.environ.get("PATH", "")


def _java_major(home: str) -> int:
    """Мажорная версия JDK из файла release каталога (0, если не удалось прочитать)."""
    try:
        for line in (Path(home) / "release").read_text(encoding="utf-8").splitlines():
            if line.startswith("JAVA_VERSION="):
                parts = line.split("=", 1)[1].strip('"').split(".")
                return int(parts[1]) if parts[0] == "1" else int(parts[0])
    except (OSError, ValueError, IndexError):
        pass
    return 0


def _use_java17() -> None:
    """Spark 4 требует Java 17+ (class file 61): если JAVA_HOME старее, ищем установленный JDK 17."""
    if _java_major(os.environ.get("JAVA_HOME", "")) >= 17:
        return
    roots = [
        Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / n
        for n in ("Microsoft", "Eclipse Adoptium")
    ]
    found = next(
        (p for root in roots for p in sorted(root.glob("jdk-17*")) if _java_major(str(p)) >= 17), None
    )
    if found:
        os.environ["JAVA_HOME"] = str(found)


def get_spark() -> SparkSession:
    """Создать локальный SparkSession (12 ядер или SPARK_CORES, без UI)."""
    _use_java17()
    cores = os.environ.get("SPARK_CORES", "12")
    return (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("gh-archive-etl")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "24")
        .config("spark.driver.memory", "8g")
        .getOrCreate()
    )
