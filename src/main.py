"""CLI стадий: python -m src.main --stage transform|quality|silver|gold|reconcile"""

from __future__ import annotations

import argparse
from pathlib import Path

from .checkpoint import mark_failed
from .config import load_config
from .dwh import Dwh
from .marts import Marts
from .quality import QualityGate
from .reconcile import Reconcile
from .silver import build_silver
from .spark_session import get_spark
from .transform import Transformer


def parse_args() -> argparse.Namespace:
    """Разобрать аргументы командной строки."""
    parser = argparse.ArgumentParser(prog="python -m src.main")
    parser.add_argument(
        "--stage", required=True, choices=["transform", "quality", "silver", "gold", "reconcile"]
    )
    parser.add_argument("--simulate-failure", metavar="FILE")
    return parser.parse_args()


def run_stage(stage: str, spark, cfg: dict) -> dict:
    """Выполнить стадию пайплайна по имени."""
    if stage == "transform":
        return Transformer(spark, cfg).run()
    if stage == "quality":
        return QualityGate(spark, cfg).run()
    if stage == "silver":
        return build_silver(spark, cfg)
    if stage == "gold":
        return {**Dwh(spark, cfg).run(), **Marts(spark, cfg).run()}
    return Reconcile(spark, cfg).run()


def main() -> int:
    """Запустить стадию пайплайна по configs/pipeline_config.json."""
    args = parse_args()
    cfg = load_config("pipeline_config")
    if args.simulate_failure:
        mark_failed(Path(cfg["paths"]["state"]) / "checkpoint.json", args.simulate_failure)
    spark = get_spark()
    try:
        result = run_stage(args.stage, spark, cfg)
    finally:
        spark.stop()
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
