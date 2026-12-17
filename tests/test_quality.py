"""Тесты Quality Gate: PASS/FAIL-ветки, quality_log.json и alerts.json."""

from __future__ import annotations

import json
from pathlib import Path

from src.quality import QualityGate

CLEAN_SCHEMA = "id string, repo_name string, actor_login string, created_at timestamp, payload_size bigint"


def make_cfg(tmp_path):
    """Конфиг Quality Gate с путями внутри tmp_path."""
    return {
        "source": {"window": {"start": "2025-01-01", "end": "2025-01-01"}},
        "paths": {
            "clean": str(tmp_path / "clean"),
            "rejected": str(tmp_path / "rejected"),
            "reports": str(tmp_path / "reports"),
        },
        "quality_thresholds": {
            "max_rejected_ratio": 0.05,
            "max_null_ratio_required": 0.01,
            "max_large_payload_ratio": 0.001,
        },
    }


def write_clean(spark, path, count):
    """Записать count чистых событий в CLEAN-Parquet (через jsonl-файл)."""
    data = Path(path).with_suffix(".json")
    rows = [
        {
            "id": f"e{i}",
            "repo_name": "owner/alpha",
            "actor_login": "alice",
            "created_at": f"2025-01-01 00:{i % 60:02d}:00",
            "payload_size": 1,
        }
        for i in range(count)
    ]
    data.write_text("\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8")
    spark.read.schema(CLEAN_SCHEMA).json(str(data)).write.parquet(str(path))


def write_rejected(spark, path, count):
    """Записать count отклонённых событий в REJECTED-JSONL."""
    Path(path).mkdir(parents=True, exist_ok=True)
    lines = [json.dumps({"reject_reason": "parse_error"}) for _ in range(count)]
    (Path(path) / "part-00000.json").write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_quality_gate_passes(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_clean(spark, cfg["paths"]["clean"], 100)
    write_rejected(spark, cfg["paths"]["rejected"], 1)

    result = QualityGate(spark, cfg).run()

    assert result == {"status": "PASS", "clean": 100, "rejected": 1}
    log = json.loads((tmp_path / "reports" / "quality_log.json").read_text(encoding="utf-8"))
    assert log["status"] == "PASS"
    assert len(log["rules"]) == 6
    assert all(rule["status"] == "PASS" for rule in log["rules"])
    assert json.loads((tmp_path / "reports" / "alerts.json").read_text(encoding="utf-8")) == []


def test_quality_gate_fails_on_rejected_ratio(tmp_path, spark):
    cfg = make_cfg(tmp_path)
    write_clean(spark, cfg["paths"]["clean"], 1)
    write_rejected(spark, cfg["paths"]["rejected"], 10)

    result = QualityGate(spark, cfg).run()

    assert result["status"] == "FAIL"
    alerts = json.loads((tmp_path / "reports" / "alerts.json").read_text(encoding="utf-8"))
    assert any(a["rule"] == "rejected_ratio" and a["status"] == "FAIL" for a in alerts)
