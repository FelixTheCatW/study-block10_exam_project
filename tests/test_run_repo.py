"""Тесты полного цикла по одному репозиторию: src.run_repo (RAW → DAG → отчёты)."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path

import pytest

from src.config import load_config
from src.run_repo import RepoRun, make_cfg, parse_repo
from src.transform import raw_path

REPO = "FelixTheCatW/demo"


def event(**kw):
    """JSON события GH Archive репозитория REPO с дефолтными полями."""
    base = {
        "id": "e1",
        "type": "PushEvent",
        "created_at": "2025-01-01T00:10:00Z",
        "actor": {"id": 1, "login": "FelixTheCatW"},
        "repo": {"id": 99, "name": REPO},
        "payload": {},
    }
    base.update(kw)
    return json.dumps(base)


PR = {"number": 5, "created_at": "2025-01-01T01:00:00Z"}
LINES = [
    event(id="e1", payload={"size": 2}),
    event(id="e2", payload={"size": 5}),
    event(id="e3", type="WatchEvent"),
    event(id="e4", type="ForkEvent"),
    event(
        id="e5",
        type="PullRequestEvent",
        created_at="2025-01-01T01:10:00Z",
        payload={"action": "opened", "number": 5, "pull_request": {**PR, "merged": False}},
    ),
    event(
        id="e6",
        type="PullRequestEvent",
        created_at="2025-01-01T03:10:00Z",
        payload={
            "action": "closed",
            "number": 5,
            "pull_request": {**PR, "merged": True, "merged_at": "2025-01-01T03:00:00Z"},
        },
    ),
    event(
        id="e7",
        type="IssuesEvent",
        created_at="2025-01-01T04:00:00Z",
        payload={"action": "opened", "issue": {"number": 3, "created_at": "2025-01-01T04:00:00Z"}},
    ),
    event(id="e9", created_at="2024-12-30T00:00:00Z"),  # вне окна → REJECTED
]


def prepare_base(tmp_path):
    """Базовый конфиг с RAW/отчётами в tmp_path: один часовой файл и манифест."""
    base = load_config("pipeline_config")
    base["source"]["hours"] = [0]
    base["paths"]["raw"] = str(tmp_path / "data" / "raw")
    base["paths"]["reports"] = str(tmp_path / "reports")
    raw = Path(base["paths"]["raw"])
    path = raw_path(raw, "2025-01-01-0.json.gz")
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(LINES) + "\n")
    manifest = {
        "files": {
            "2025-01-01-0.json.gz": {
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "bytes": path.stat().st_size,
                "rows_total": len(LINES),
            }
        }
    }
    (raw / "raw_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return base


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("FelixTheCatW/CoinVision", "FelixTheCatW/CoinVision"),
        ("https://github.com/FelixTheCatW/CoinVision", "FelixTheCatW/CoinVision"),
        ("https://github.com/FelixTheCatW/CoinVision.git/", "FelixTheCatW/CoinVision"),
    ],
)
def test_parse_repo_accepts_name_and_url(value, expected):
    assert parse_repo(value) == expected


def test_parse_repo_rejects_profile_and_garbage():
    with pytest.raises(SystemExit):
        parse_repo("https://github.com/FelixTheCatW")
    with pytest.raises(SystemExit):
        parse_repo("not a repo")


def test_make_cfg_isolates_run_and_maps_unknown_repo_to_other(tmp_path):
    base = prepare_base(tmp_path)

    cfg = make_cfg(base, REPO, "2025-01-01", "2025-01-02")

    run = tmp_path / "data" / "runs" / "felixthecatw__demo"
    reports = tmp_path / "reports" / "runs" / "felixthecatw__demo"
    assert cfg["source"]["window"] == {"start": "2025-01-01", "end": "2025-01-02"}
    assert cfg["topics_mapping"] == {REPO: "other"}
    assert Path(cfg["paths"]["clean"]) == run / "clean"
    assert Path(cfg["paths"]["silver"]) == run / "silver"
    assert Path(cfg["paths"]["gold"]) == run / "gold"
    assert Path(cfg["paths"]["state"]) == run / "state"
    assert Path(cfg["paths"]["raw"]) == tmp_path / "data" / "raw"
    assert Path(cfg["paths"]["reports"]) == reports
    assert Path(cfg["paths"]["repo_report"]) == reports / "repo_report"


def test_make_cfg_keeps_known_topic_and_rejects_bad_window(tmp_path):
    base = prepare_base(tmp_path)

    assert make_cfg(base, "pytorch/pytorch", "2025-01-01", "2025-01-01")["topics_mapping"] == {
        "pytorch/pytorch": "ml"
    }
    with pytest.raises(SystemExit):
        make_cfg(base, REPO, "2025-01-02", "2025-01-01")
    with pytest.raises(SystemExit):
        make_cfg(base, REPO, "2025-13-01", "2025-13-02")


def test_run_repo_full_cycle(tmp_path, spark):
    base = prepare_base(tmp_path)
    cfg = make_cfg(base, REPO, "2025-01-01", "2025-01-01")
    reports = Path(cfg["paths"]["reports"])
    reports.mkdir(parents=True, exist_ok=True)
    (reports / "report_config.json").write_text(
        json.dumps({"period": {"start": "2000-01-01", "end": "2000-01-02"}, "topic": None, "repo": None}),
        encoding="utf-8",
    )

    result = RepoRun(spark, cfg, REPO).run()

    assert result["download"] == {"files": 1, "downloaded": 0, "skipped": 1, "bytes": 0}
    assert result["dag"]["status"] == "ok" and result["dag"]["tasks"] == 9
    assert result["report"]["events"] == len(LINES) - 1
    conf = json.loads((reports / "report_config.json").read_text(encoding="utf-8"))
    assert conf["period"] == {"start": "2025-01-01", "end": "2025-01-01"}
    for name in (
        "bi_report.html",
        "quality_log.json",
        "final_report.json",
        "baseline_kpi.json",
        "run_summary.json",
    ):
        assert (reports / name).exists(), name
    summary = json.loads((reports / "run_summary.json").read_text(encoding="utf-8"))
    assert summary["results"]["transform"]["rows_clean"] == len(LINES) - 1
    assert summary["results"]["transform"]["rows_rejected"] == 1
    assert summary["results"]["reconcile"]["status"] == "passed"
    html = Path(result["report"]["html"])
    assert html.exists() and html.parent == Path(cfg["paths"]["repo_report"])
    assert len(list(html.parent.glob("*.png"))) == 9
    text = html.read_text(encoding="utf-8")
    assert "Отчёт по репозиторию FelixTheCatW/demo" in text
    assert "тема: other" in text
    assert "окно: 2025-01-01…2025-01-01" in text
