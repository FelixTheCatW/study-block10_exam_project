"""Тесты Silver: дедуп по id, партиционирование event_month, NOOP, dynamic overwrite."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from helpers import clean_row, write_clean

from src.silver import build_silver


def make_cfg(tmp_path):
    """Конфиг стадии silver с путями внутри tmp_path."""
    return {
        "paths": {"clean": str(tmp_path / "clean"), "silver": str(tmp_path / "silver")},
        "partition_by": "event_month",
    }


def test_silver_dedups_and_partitions(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_clean(
        spark,
        cfg["paths"]["clean"],
        [
            clean_row("e1", "2025-01-01 10:00:00"),
            clean_row("e1", "2025-01-01 10:30:00"),
            clean_row("e2", "2025-02-01 00:00:00"),
        ],
    )

    result = build_silver(spark, cfg)

    assert result == {"rows": 2, "partitions": 2, "status": "done"}
    silver = spark.read.parquet(cfg["paths"]["silver"])
    assert silver.count() == silver.select("id").distinct().count() == 2
    assert silver.filter("id = 'e1'").first().created_at == datetime(2025, 1, 1, 10, 0)
    assert Path(cfg["paths"]["silver"], "event_month=2025-01").is_dir()
    assert Path(cfg["paths"]["silver"], "event_month=2025-02").is_dir()


def test_silver_second_run_is_noop(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_clean(spark, cfg["paths"]["clean"], [clean_row("e1", "2025-01-01 10:00:00")])
    build_silver(spark, cfg)

    assert build_silver(spark, cfg) == {"rows": 0, "partitions": 0, "status": "noop"}


def test_silver_overwrites_only_touched_month(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_clean(spark, cfg["paths"]["clean"], [clean_row("e1", "2025-01-01 10:00:00")])
    build_silver(spark, cfg)
    write_clean(spark, cfg["paths"]["clean"], [clean_row("e2", "2025-02-01 00:00:00")])

    result = build_silver(spark, cfg)

    assert result == {"rows": 2, "partitions": 2, "status": "done"}
    ids = {row.id for row in spark.read.parquet(cfg["paths"]["silver"]).collect()}
    assert ids == {"e1", "e2"}
