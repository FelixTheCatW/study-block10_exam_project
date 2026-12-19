"""Полный цикл по одному репозиторию: python -m src.run_repo owner/repo [--start YYYY-MM-DD --end YYYY-MM-DD]."""

from __future__ import annotations

import argparse
import json
from copy import deepcopy
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from .config import load_config, repo_slug
from .extract import download_missing_raw, parse_target
from .orchestrator import Orchestrator
from .repo_report import RepoReport
from .spark_session import get_spark


def parse_repo(value: str) -> str:
    """owner/repo из аргумента; допускается URL https://github.com/owner/repo(.git)."""
    text = value.strip().rstrip("/")
    for prefix in ("https://", "http://"):
        text = text.removeprefix(prefix)
    text = text.removeprefix("github.com/")
    text = text.removesuffix(".git")
    parts = text.split("/")
    if len(parts) < 2:
        raise SystemExit(f"нужно имя репозитория owner/repo (или ссылка на него), получено {value!r}")
    repo = f"{parts[0]}/{parts[1]}"
    kind, _normalized = parse_target(repo)
    if kind != "repo":
        raise SystemExit(f"нужно имя репозитория owner/repo, получено {value!r}")
    return repo


def make_cfg(base: dict, repo: str, start: str, end: str) -> dict:
    """Конфиг прогона одного репозитория: окно, тема и изолированные каталоги результата."""
    try:
        first, last = date.fromisoformat(start), date.fromisoformat(end)
    except ValueError as exc:
        raise SystemExit(f"некорректная дата окна (нужно YYYY-MM-DD): {exc}") from exc
    if first > last:
        raise SystemExit(f"дата начала {start} позже даты конца {end}")
    cfg = deepcopy(base)
    cfg["source"]["window"].update({"start": start, "end": end})
    # Срез одного репозитория мал, а в REJECTED попадают и глобальные битые строки raw — порог ослаблен.
    cfg["quality_thresholds"]["max_rejected_ratio"] = 0.5
    topic = next(
        (value for name, value in cfg["topics_mapping"].items() if name.strip().lower() == repo.lower()),
        "other",
    )
    cfg["topics_mapping"] = {repo: topic}
    slug = repo_slug(repo)
    run_dir = str(Path(cfg["paths"]["raw"]).parent / "runs" / slug)
    reports = str(Path(cfg["paths"]["reports"]) / "runs" / slug)
    cfg["paths"].update(
        {
            "clean": f"{run_dir}/clean",
            "rejected": f"{run_dir}/rejected",
            "silver": f"{run_dir}/silver",
            "gold": f"{run_dir}/gold",
            "state": f"{run_dir}/state",
            "reports": reports,
            "repo_report": f"{reports}/repo_report",
        }
    )
    return cfg


class RepoRun:
    """Полный цикл одного репозитория: докачка RAW, DAG стадий и отчёт по репозиторию."""

    def __init__(self, spark: SparkSession, cfg: dict, repo: str):
        self.spark = spark
        self.cfg = cfg
        self.repo = repo

    def run(self) -> dict:
        """Докачать недостающие RAW-файлы окна, прогнать стадии DAG и (при успехе) собрать отчёт."""
        download = download_missing_raw(self.cfg)
        # Конфиг BI-отчёта перезаписываем всегда: иначе после смены окна/репо остаётся старый.
        reports = Path(self.cfg["paths"]["reports"])
        reports.mkdir(parents=True, exist_ok=True)
        conf = {"period": self.cfg["source"]["window"], "topic": None, "repo": None}
        (reports / "report_config.json").write_text(
            json.dumps(conf, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        dag = Orchestrator(self.spark, self.cfg).run()
        report = RepoReport(self.spark, self.cfg, self.repo).run() if dag["status"] == "ok" else None
        return {"repo": self.repo, "download": download, "dag": dag, "report": report}


def parse_args() -> argparse.Namespace:
    """Репозиторий и необязательное окно дат (по умолчанию — source.window из pipeline_config)."""
    parser = argparse.ArgumentParser(prog="python -m src.run_repo")
    parser.add_argument("repo", help="owner/repo или https://github.com/owner/repo")
    parser.add_argument("--start", help="начало окна YYYY-MM-DD (по умолчанию из конфига)")
    parser.add_argument("--end", help="конец окна YYYY-MM-DD (по умолчанию из конфига)")
    parser.add_argument("--base-url", help="переопределить источник RAW (например, зеркало HF)")
    return parser.parse_args()


def main() -> int:
    """Полный цикл по репозиторию: RAW → ... → отчёты в reports/runs/<owner__repo>/."""
    args = parse_args()
    base = load_config("pipeline_config")
    if args.base_url:
        base["source"]["base_url"] = args.base_url
    window = base["source"]["window"]
    repo = parse_repo(args.repo)
    cfg = make_cfg(base, repo, args.start or window["start"], args.end or window["end"])
    spark = get_spark()
    try:
        result = RepoRun(spark, cfg, repo).run()
    finally:
        spark.stop()
    print(result)
    return 0 if result["dag"]["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
