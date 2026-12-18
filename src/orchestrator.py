"""Оркестратор §7: Extract → Transform → Quality → Silver → Gold → Reconcile → Metrics → Charts → Report."""

from __future__ import annotations

import json
import time
from pathlib import Path

from pyspark.sql import SparkSession

from .charts import Charts
from .checkpoint import load_checkpoint, now_iso, pending
from .dwh import Dwh
from .marts import Marts
from .metrics import Metrics
from .quality import QualityGate
from .reconcile import Reconcile
from .report import Report
from .silver import build_silver
from .transform import Transformer, window_files

STAGES = ("extract", "transform", "quality", "silver", "gold", "reconcile", "metrics", "charts", "report")


def extract_check(cfg: dict) -> dict:
    """Покрытие RAW окном и манифестом (без сети): файлы, pending, строки."""
    raw = Path(cfg["paths"]["raw"])
    manifest = json.loads((raw / "raw_manifest.json").read_text(encoding="utf-8"))["files"]
    names = [name for name in window_files(cfg) if name in manifest]
    checkpoint = load_checkpoint(Path(cfg["paths"]["state"]) / "checkpoint.json")
    return {
        "files": len(names),
        "pending": len(pending(names, checkpoint, manifest)),
        "rows_total": sum(int(manifest[name].get("rows_total", 0)) for name in names),
    }


def run_stage(name: str, spark: SparkSession, cfg: dict) -> dict:
    """Выполнить стадию пайплайна по имени."""
    if name == "extract":
        return extract_check(cfg)
    if name == "transform":
        return Transformer(spark, cfg).run()
    if name == "quality":
        return QualityGate(spark, cfg).run()
    if name == "silver":
        return build_silver(spark, cfg)
    if name == "gold":
        return {**Dwh(spark, cfg).run(), **Marts(spark, cfg).run()}
    if name == "reconcile":
        return Reconcile(spark, cfg).run()
    if name == "metrics":
        return Metrics(spark, cfg).run()
    if name == "charts":
        return Charts(spark, cfg).run()
    return Report(spark, cfg).run()


class Orchestrator:
    """DAG стадий с task_log.jsonl, timings.csv, alerts.json, run_summary.json."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.reports = Path(cfg["paths"]["reports"])

    def write(self, log: list[dict], timings: dict, results: dict, started: str, status: str) -> None:
        """Записать task_log.jsonl, timings.csv, run_summary.json, дополнить alerts.json."""
        self.reports.mkdir(parents=True, exist_ok=True)
        (self.reports / "task_log.jsonl").write_text(
            "\n".join(json.dumps(entry, ensure_ascii=False) for entry in log) + "\n", encoding="utf-8"
        )
        (self.reports / "timings.csv").write_text(
            "task,seconds\n" + "\n".join(f"{name},{seconds}" for name, seconds in timings.items()) + "\n",
            encoding="utf-8",
        )
        summary = {
            "started_at": started,
            "finished_at": now_iso(),
            "status": status,
            "timings": timings,
            "results": results,
        }
        (self.reports / "run_summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        alerts_path = self.reports / "alerts.json"
        alerts = json.loads(alerts_path.read_text(encoding="utf-8")) if alerts_path.exists() else []
        for entry in log:
            if entry["status"] in ("skipped", "failed"):
                alerts.append(
                    {"rule": entry["task"], "status": entry["status"].upper(), "value": entry["details"]}
                )
        alerts_path.write_text(json.dumps(alerts, ensure_ascii=False, indent=2), encoding="utf-8")

    def run(self) -> dict:
        """Прогнать все стадии; после Quality FAIL остальные пропускаются."""
        started = now_iso()
        log, timings, results = [], {}, {}
        skipped, status = False, "ok"
        for name in STAGES:
            if skipped:
                log.append(
                    {
                        "task": name,
                        "started_at": now_iso(),
                        "finished_at": now_iso(),
                        "status": "skipped",
                        "details": {},
                    }
                )
                continue
            task_started, t0 = now_iso(), time.perf_counter()
            try:
                result, task_status = run_stage(name, self.spark, self.cfg), "ok"
            except Exception as exc:  # noqa: BLE001 — сбой задачи фиксируется в task_log и прерывает DAG
                result, task_status, status, skipped = {"error": str(exc)}, "failed", f"failed:{name}", True
            timings[name] = round(time.perf_counter() - t0, 3)
            results[name] = result
            log.append(
                {
                    "task": name,
                    "started_at": task_started,
                    "finished_at": now_iso(),
                    "status": task_status,
                    "details": result,
                }
            )
            if name == "quality" and task_status == "ok" and result.get("status") != "PASS":
                status, skipped = "quality_failed", True
        self.write(log, timings, results, started, status)
        return {"status": status, "tasks": len(log), "timings": timings}
