"""Тесты сверок §10: final_report.json, статусы passed/failed."""

from __future__ import annotations

import json

from helpers import write_clean
from test_marts import ROWS

from src.dwh import Dwh
from src.marts import Marts
from src.reconcile import Reconcile
from src.silver import build_silver


def prepare(tmp_path, spark):
    """Собрать CLEAN → Silver → DWH → витрины; вернуть конфиг с путями."""
    cfg = {
        "paths": {
            "clean": str(tmp_path / "clean"),
            "silver": str(tmp_path / "silver"),
            "gold": str(tmp_path / "gold"),
            "reports": str(tmp_path / "reports"),
        },
        "partition_by": "event_month",
    }
    write_clean(spark, cfg["paths"]["clean"], ROWS)
    build_silver(spark, cfg)
    Dwh(spark, cfg).run()
    Marts(spark, cfg).run()
    return cfg


def report(tmp_path):
    """Прочитать final_report.json."""
    return json.loads((tmp_path / "reports" / "final_report.json").read_text(encoding="utf-8"))


def test_reconcile_passes(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    result = Reconcile(spark, cfg).run()

    assert result == {"status": "passed", "failed": []}
    data = report(tmp_path)
    checks = {c["check"]: c for c in data["checks"]}
    assert len(checks) == 3
    assert checks["count_clean_silver_gold"]["expected"] == 8
    assert checks["count_clean_silver_gold"]["actual"] == {"silver": 8, "daily_mart": 8, "topic_mart": 8}
    assert checks["commits_sum"]["expected"] == 8
    assert checks["uniqueness_dims"]["actual"] == {"dim_repo": 2, "duplicate_ids": 0}
    assert all(c["status"] == "passed" for c in checks.values())


def test_reconcile_fails_on_dim_mismatch(tmp_path, spark):
    cfg = prepare(tmp_path, spark)
    dim_repo = spark.read.parquet(cfg["paths"]["gold"] + "/dwh/dim_repo")
    dim_repo.limit(1).write.mode("overwrite").parquet(cfg["paths"]["gold"] + "/dwh/dim_repo")

    result = Reconcile(spark, cfg).run()

    assert result == {"status": "failed", "failed": ["uniqueness_dims"]}
    assert report(tmp_path)["status"] == "failed"
