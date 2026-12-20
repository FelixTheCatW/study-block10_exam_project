"""Тесты отчёта: PNG-графики, автономный bi_report.html, фильтры report_config.json, insights."""

from __future__ import annotations

import json
from pathlib import Path

from test_marts import prepare

from src.charts import Charts
from src.metrics import Metrics
from src.report import Report

REPORT_CFG = {"period": {"start": "2025-01-01", "end": "2025-02-04"}}


def build(tmp_path, spark):
    """Собрать фикстуру Silver/Gold + baseline KPI + графики; вернуть конфиг."""
    cfg = prepare(tmp_path, spark)
    cfg["source"] = {"window": REPORT_CFG["period"]}
    cfg["paths"]["reports"] = str(tmp_path / "reports")
    Charts(spark, cfg).run()
    Metrics(spark, cfg).run()
    return cfg


def test_charts_write_four_png(tmp_path, spark):
    cfg = prepare(tmp_path, spark)
    cfg["paths"]["reports"] = str(tmp_path / "reports")

    paths = Charts(spark, cfg).run()

    assert set(paths) == {"heatmap", "pareto", "slope", "funnel"}
    for path in paths.values():
        assert Path(path).read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_report_is_standalone_with_kpi_and_charts(tmp_path, spark):
    cfg = build(tmp_path, spark)

    result = Report(spark, cfg).run()

    assert result == {
        "events": 8,
        "html": str(tmp_path / "reports" / "bi_report.html"),
        "insights": 5,
    }
    html = (tmp_path / "reports" / "bi_report.html").read_text(encoding="utf-8")
    assert "development_pulse" in html and "community_engagement" in html
    assert html.count("data:image/png;base64,") == 4
    assert html.count("https://github.com/") == 2
    assert 'href="repos/a__r1/report.html"' in html and 'href="repos/b__r2/report.html"' in html
    assert 'href="https://github.com/a/r1"' in html and 'href="https://github.com/b/r2"' in html
    assert "Репозитории анализа (2)" in html and "Топ-10" not in html
    insights = json.loads((tmp_path / "reports" / "business_insights.json").read_text(encoding="utf-8"))
    assert any("ml" in text for text in insights)
    assert json.loads((tmp_path / "reports" / "dashboard_spec.json").read_text(encoding="utf-8"))["filters"]
    conf = json.loads((tmp_path / "reports" / "report_config.json").read_text(encoding="utf-8"))
    assert conf["topic"] is None and conf["period"] == REPORT_CFG["period"]


def test_report_filter_recomputes_cards(tmp_path, spark):
    cfg = build(tmp_path, spark)
    (tmp_path / "reports" / "report_config.json").write_text(
        json.dumps({**REPORT_CFG, "topic": "diffusion", "repo": None}), encoding="utf-8"
    )

    result = Report(spark, cfg).run()

    assert result["events"] == 3
    html = (tmp_path / "reports" / "bi_report.html").read_text(encoding="utf-8")
    assert ">diffusion<" in html and ">ml<" not in html
