"""Command-line entry point of the testes_qualidade task of the Lakeflow Job.

credit-quality --catalog credit_dev --schema gold

Runs every check of every contract in ``contracts/`` against the published tables and
fails the task (exit code 1) when any check finds a violation.
"""

from __future__ import annotations

import argparse
import json
import sys

from credit_lakehouse.quality.contracts import load_contracts, run_checks


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-quality")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True, help="Gold schema")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    results = run_checks(
        lambda sql: spark.sql(sql).first()[0], load_contracts(), args.catalog, args.schema
    )
    for r in results:
        print(json.dumps({"contrato": r.contrato, "regra": r.nome, "violacoes": r.violacoes}))
    failed = [r for r in results if not r.passou]
    if failed:
        names = ", ".join(f"{r.contrato}.{r.nome} ({r.violacoes})" for r in failed)
        print(f"FALHOU: {names}", file=sys.stderr)
        return 1
    print(f"OK: {len(results)} verificações, nenhuma violação")
    return 0


if __name__ == "__main__":
    sys.exit(main())
