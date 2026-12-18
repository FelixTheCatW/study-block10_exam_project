"""Тесты оркестратора §7: DAG, task_log.jsonl, run_summary.json, пропуск Report при FAIL Quality."""

from __future__ import annotations

import json

from helpers import write_clean
from test_marts import ROWS

from src.orchestrator import STAGES, Orchestrator


def make_cfg(tmp_path, spark):
    """Конфиг DAG с путями внутри tmp_path и контрактом стадий."""
    cfg = {
        "source": {"window": {"start": "2025-01-01", "end": "2025-02-04"}, "hours": None},
        "paths": {
            key: str(tmp_path / key)
            for key in ("raw", "clean", "rejected", "silver", "gold", "reports", "state")
        },
        "partition_by": "event_month",
        "quality_thresholds": {
            "max_rejected_ratio": 0.05,
            "max_null_ratio_required": 0.01,
            "max_large_payload_ratio": 0.001,
        },
        "allowed_event_types": [
            "PushEvent",
            "WatchEvent",
            "PullRequestEvent",
            "IssuesEvent",
            "ForkEvent",
        ],
        "topics_mapping": {"a/r1": "ml", "b/r2": "diffusion"},
    }
    (tmp_path / "raw").mkdir()
    (tmp_path / "raw" / "raw_manifest.json").write_text('{"files": {}}', encoding="utf-8")
    write_clean(spark, cfg["paths"]["clean"], ROWS)
    rejected = tmp_path / "rejected"
    rejected.mkdir()
    (rejected / "part-00000.json").write_text("", encoding="utf-8")
    return cfg


def fake_rejected(tmp_path, count):
    """Записать count отклонённых событий (для FAIL Quality)."""
    lines = "\n".join(json.dumps({"reject_reason": "parse_error"}) for _ in range(count))
    (tmp_path / "rejected" / "part-00000.json").write_text(lines + "\n", encoding="utf-8")


def task_log(tmp_path):
    """Прочитать reports/task_log.jsonl."""
    text = (tmp_path / "reports" / "task_log.jsonl").read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines()]


def test_full_dag_writes_artifacts(tmp_path, spark):
    cfg = make_cfg(tmp_path, spark)

    result = Orchestrator(spark, cfg).run()

    assert result["status"] == "ok" and result["tasks"] == len(STAGES)
    log = task_log(tmp_path)
    assert [entry["task"] for entry in log] == list(STAGES)
    assert all(entry["status"] == "ok" for entry in log)
    reports = tmp_path / "reports"
    for name in (
        "run_summary.json",
        "alerts.json",
        "timings.csv",
        "quality_log.json",
        "final_report.json",
        "metrics_dictionary.json",
        "baseline_kpi.json",
        "dashboard_spec.json",
        "business_insights.json",
        "report_config.json",
        "bi_report.html",
    ):
        assert (reports / name).exists(), name
    summary = json.loads((reports / "run_summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "ok"
    assert summary["results"]["transform"] == {
        "files": 0,
        "rows_clean": 0,
        "rows_rejected": 0,
        "status": "noop",
    }
    timings = (reports / "timings.csv").read_text(encoding="utf-8").splitlines()
    assert timings[0] == "task,seconds" and len(timings) == len(STAGES) + 1


def test_dag_skips_report_after_quality_fail(tmp_path, spark):
    cfg = make_cfg(tmp_path, spark)
    fake_rejected(tmp_path, 10)

    result = Orchestrator(spark, cfg).run()

    assert result["status"] == "quality_failed"
    log = task_log(tmp_path)
    statuses = {entry["task"]: entry["status"] for entry in log}
    assert statuses["quality"] == "ok" and statuses["silver"] == "skipped"
    assert all(statuses[name] == "skipped" for name in STAGES[4:])
    assert not (tmp_path / "reports" / "bi_report.html").exists()
    alerts = json.loads((tmp_path / "reports" / "alerts.json").read_text(encoding="utf-8"))
    assert any(alert["rule"] == "report" and alert["status"] == "SKIPPED" for alert in alerts)
