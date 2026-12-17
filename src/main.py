"""CLI стадий transform и quality: python -m src.main --stage ..."""

from __future__ import annotations

import argparse
from pathlib import Path

from .checkpoint import mark_failed
from .config import load_config
from .quality import QualityGate
from .spark_session import get_spark
from .transform import Transformer


def parse_args() -> argparse.Namespace:
    """Разобрать аргументы командной строки."""
    parser = argparse.ArgumentParser(prog="python -m src.main")
    parser.add_argument("--stage", required=True, choices=["transform", "quality"])
    parser.add_argument("--simulate-failure", metavar="FILE")
    return parser.parse_args()


def main() -> int:
    """Запустить стадию пайплайна по configs/pipeline_config.json."""
    args = parse_args()
    cfg = load_config("pipeline_config")
    if args.simulate_failure:
        mark_failed(Path(cfg["paths"]["state"]) / "checkpoint.json", args.simulate_failure)
    spark = get_spark()
    try:
        result = Transformer(spark, cfg).run() if args.stage == "transform" else QualityGate(spark, cfg).run()
    finally:
        spark.stop()
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
