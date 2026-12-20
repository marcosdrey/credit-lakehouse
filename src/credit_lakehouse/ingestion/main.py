"""Command-line entry point of the ingestion tasks of the Lakeflow Job.

credit-ingest lakebase --source-catalog credit_core_dev --source-schema credit_core \
    --catalog credit_dev --schema bronze
credit-ingest files --landing-path /Volumes/credit_dev/landing/arquivos \
    --autoloader-path /Volumes/credit_dev/bronze/autoloader --catalog credit_dev --schema bronze
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-ingest")
    sub = parser.add_subparsers(dest="command", required=True)

    lb = sub.add_parser("lakebase", help="incremental extraction by updated_at + MERGE")
    lb.add_argument("--source-catalog", required=True)
    lb.add_argument("--source-schema", required=True)
    lb.add_argument("--catalog", required=True)
    lb.add_argument("--schema", required=True)

    files = sub.add_parser("files", help="Auto Loader on the monthly CSV files")
    files.add_argument("--landing-path", required=True)
    files.add_argument("--autoloader-path", required=True)
    files.add_argument("--catalog", required=True)
    files.add_argument("--schema", required=True)
    return parser


def get_spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    spark = get_spark()
    if args.command == "lakebase":
        from credit_lakehouse.ingestion.lakebase_extract import extract_all

        results = extract_all(
            spark, args.source_catalog, args.source_schema, args.catalog, args.schema
        )
        for r in results:
            print(json.dumps(asdict(r)))
    else:
        from credit_lakehouse.ingestion.autoloader import ingest_all

        result = ingest_all(
            spark, args.landing_path, args.autoloader_path, args.catalog, args.schema
        )
        print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
