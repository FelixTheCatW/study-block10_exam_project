"""Тесты KPI §8: 4 карточки, signature-метрики, baseline_kpi.json и словарь метрик."""

from __future__ import annotations

import json

from test_marts import prepare

from src.metrics import Metrics


def test_metrics_kpi_and_signature(tmp_path, spark):
    cfg = prepare(tmp_path, spark)
    cfg["source"] = {"window": {"start": "2025-01-01", "end": "2025-02-04"}}
    cfg["paths"]["reports"] = str(tmp_path / "reports")

    result = Metrics(spark, cfg).run()

    assert result["development_pulse"] == 2.6667
    assert result["community_engagement"] == 0.375
    assert result["contributor_breadth"] == 625.0
    assert result["topic_momentum"] == {"diffusion": -1.0, "ml": 0.0}

    baseline = json.loads((tmp_path / "reports" / "baseline_kpi.json").read_text(encoding="utf-8"))
    signature = baseline["signature"]
    assert signature["noise_ratio"] == 0.25
    assert signature["discussion_ratio"] == 0.125
    assert signature["pr_merge_rate"] == 1.0
    assert signature["pr_merge_velocity_median_days"] == 2.0
    assert signature["commit_size_avg"] == 4.0
    assert signature["star_velocity_per_day"] == 0.6667
    assert signature["fork_to_pr_conversion"] == 1.0
    assert signature["activity_concentration_top10"] == 1.0
    assert signature["release_cadence_per_month"] == {}

    dictionary = json.loads((tmp_path / "reports" / "metrics_dictionary.json").read_text(encoding="utf-8"))
    names = {entry["name"] for entry in dictionary}
    assert {"development_pulse", "community_engagement", "contributor_breadth", "topic_momentum"} <= names
    assert {"noise_ratio", "discussion_ratio", "pr_merge_rate", "release_cadence"} <= names
    assert all({"name", "formula", "unit", "source"} <= set(entry) for entry in dictionary)

    skew = json.loads((tmp_path / "reports" / "skew_by_type.json").read_text(encoding="utf-8"))
    assert skew["total_events"] == 8 and skew["types"] == 5
    assert skew["top_share"] == 0.25 and skew["max_to_min"] == 2.0 and skew["max_to_avg"] == 1.25
    assert result["skew_max_to_avg"] == 1.25
