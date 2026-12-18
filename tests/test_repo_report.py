"""Тесты отчёта по репозиторию: 9 PNG-графиков, автономный HTML с пояснениями."""

from __future__ import annotations

from pathlib import Path

import pytest
from helpers import clean_row, write_clean

from src.repo_report import RepoReport
from src.silver import build_silver

ROWS = [
    clean_row(
        "p1",
        "2025-01-01 09:00:00",
        type="PullRequestEvent",
        actor_id=2,
        actor_login="bob",
        pr_action="opened",
        pr_number=7,
        pr_created_at="2025-01-01 09:00:00",
        pr_merged=False,
    ),
    clean_row(
        "p2",
        "2025-01-01 12:00:00",
        type="PullRequestReviewEvent",
        actor_id=3,
        actor_login="carol",
        pr_number=7,
        pr_created_at="2025-01-01 09:00:00",
        review_state="approved",
    ),
    clean_row(
        "p3",
        "2025-01-01 15:00:00",
        type="PullRequestEvent",
        actor_id=2,
        actor_login="bob",
        pr_action="closed",
        pr_number=7,
        pr_created_at="2025-01-01 09:00:00",
        pr_merged=True,
        pr_merged_at="2025-01-01 15:00:00",
    ),
    clean_row(
        "p4",
        "2025-01-02 10:00:00",
        type="PullRequestEvent",
        actor_id=2,
        actor_login="bob",
        pr_action="closed",
        pr_number=8,
        pr_created_at="2025-01-02 08:00:00",
        pr_merged=False,
    ),
    clean_row(
        "i1",
        "2025-01-01 10:00:00",
        type="IssuesEvent",
        issue_action="opened",
        issue_number=5,
        issue_created_at="2025-01-01 10:00:00",
    ),
    clean_row(
        "i2",
        "2025-01-01 13:00:00",
        type="IssueCommentEvent",
        actor_id=3,
        actor_login="carol",
        issue_number=5,
        issue_created_at="2025-01-01 10:00:00",
    ),
    clean_row(
        "i3",
        "2025-01-02 11:00:00",
        type="IssuesEvent",
        issue_action="opened",
        issue_number=6,
        issue_created_at="2025-01-02 11:00:00",
    ),
    clean_row("w1", "2025-01-01 11:00:00", type="WatchEvent", actor_id=4, actor_login="dave"),
    clean_row("w2", "2025-01-02 09:00:00", type="WatchEvent", actor_id=4, actor_login="dave"),
    clean_row("pu1", "2025-01-01 14:00:00", payload_size=3),
    clean_row("cr1", "2025-01-01 16:00:00", type="CreateEvent", actor_id=9, actor_login="dependabot[bot]"),
    clean_row("rel1", "2025-01-02 12:00:00", type="ReleaseEvent", release_tag="v1.0"),
]


def make_cfg(tmp_path):
    """Конфиг с путями внутри tmp_path (clean/silver/reports)."""
    return {
        "paths": {
            "clean": str(tmp_path / "clean"),
            "silver": str(tmp_path / "silver"),
            "reports": str(tmp_path / "reports"),
        },
        "partition_by": "event_month",
        "source": {"window": {"start": "2025-01-01", "end": "2025-01-02"}},
    }


def prepare(tmp_path, spark):
    """CLEAN → Silver для тестового репозитория a/r1."""
    cfg = make_cfg(tmp_path)
    write_clean(spark, cfg["paths"]["clean"], ROWS)
    build_silver(spark, cfg)
    return cfg


def test_repo_report_generates_charts_and_html(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    result = RepoReport(spark, cfg, "a/r1").run()

    out = Path(cfg["paths"]["reports"]) / "repos" / "a__r1"
    assert result == {"repo": "a/r1", "events": 12, "charts": 9, "html": str(out / "report.html")}
    pngs = sorted(out.glob("*.png"))
    assert len(pngs) == 9
    assert all(png.stat().st_size > 10_000 for png in pngs)

    html = (out / "report.html").read_text(encoding="utf-8")
    assert "Отчёт по репозиторию a/r1" in html
    assert html.count("data:image/png;base64,") == 9
    assert "http://" not in html and "https://" not in html
    assert "Служебные события (создание/удаление веток и тегов) — 8%" in html
    assert "PR: открыто 1, закрыто 2 (из них PR, открытые в окне, — 1), смержено по флагу payload 1" in html
    assert "Время до первого ответа: медиана 3.0 ч" in html
    assert "медиана от создания до первого ревью — 3.0 ч" in html
    assert "Акторов 5" in html
    assert "Пик активности — " in html


def test_repo_report_unknown_repo_fails(tmp_path, spark):
    cfg = prepare(tmp_path, spark)

    with pytest.raises(SystemExit):
        RepoReport(spark, cfg, "no/such-repo").run()
