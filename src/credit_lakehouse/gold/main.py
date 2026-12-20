"""Command-line entry point of the gold_incremental task of the Lakeflow Job.

credit-gold --catalog credit_dev --silver-schema silver --gold-schema gold \
    [--recompute-all true] [--fail-after fct_carteira_mensal]
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict

from credit_lakehouse.gold.incremental import FAIL_POINTS, run


def _bool(text: str) -> bool:
    if text.lower() not in ("true", "false"):
        raise argparse.ArgumentTypeError("use true or false")
    return text.lower() == "true"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-gold")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--silver-schema", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument(
        "--recompute-all", type=_bool, default=False, help="rewrite every closed month"
    )
    parser.add_argument(
        "--fail-after",
        choices=FAIL_POINTS,
        default="nenhum",
        help="raise on purpose after a step (used by the repair acceptance test)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    result = run(
        spark,
        args.catalog,
        args.silver_schema,
        args.gold_schema,
        recompute_all=args.recompute_all,
        fail_after=args.fail_after,
    )
    print(json.dumps(asdict(result), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
