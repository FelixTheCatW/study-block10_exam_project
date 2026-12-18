"""CLI стадий: python -m src.main --stage <имя> | --full"""

from __future__ import annotations

import argparse
from pathlib import Path

from .checkpoint import mark_failed
from .config import load_config
from .orchestrator import STAGES, Orchestrator, run_stage
from .spark_session import get_spark


def parse_args() -> argparse.Namespace:
    """Разобрать аргументы командной строки."""
    parser = argparse.ArgumentParser(prog="python -m src.main")
    parser.add_argument("--stage", choices=STAGES)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--simulate-failure", metavar="FILE")
    return parser.parse_args()


def main() -> int:
    """Запустить стадию или весь DAG (--full) по configs/pipeline_config.json."""
    args = parse_args()
    if not args.stage and not args.full:
        raise SystemExit("укажите --stage или --full")
    cfg = load_config("pipeline_config")
    if args.simulate_failure:
        mark_failed(Path(cfg["paths"]["state"]) / "checkpoint.json", args.simulate_failure)
    spark = get_spark()
    try:
        result = Orchestrator(spark, cfg).run() if args.full else run_stage(args.stage, spark, cfg)
    finally:
        spark.stop()
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
