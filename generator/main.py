"""Command-line entry point used by the Lakeflow Job tasks.

credit-generator ddl      --endpoint ... --database ... --schema ...
credit-generator simulate --endpoint ... --database ... --schema ... --days 1 \
    --landing-path /Volumes/<catalog>/<schema>/<volume>
credit-generator fingerprint --endpoint ... --database ... --schema ...
"""

from __future__ import annotations

import argparse
import io
import json
import sys
from datetime import date

from generator.simulate import (
    DEFAULT_CUSTOMERS,
    DEFAULT_PROPOSALS_PER_DAY,
    DEFAULT_SEED,
    DEFAULT_START_DATE,
    SimConfig,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-generator")
    parser.add_argument("command", choices=["ddl", "simulate", "fingerprint", "drop"])
    parser.add_argument("--endpoint", required=True, help="projects/<p>/branches/<b>/endpoints/<e>")
    parser.add_argument("--database", default="databricks_postgres")
    parser.add_argument("--schema", default="credit_core")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--start-date", type=date.fromisoformat, default=DEFAULT_START_DATE)
    parser.add_argument("--days", type=int, default=1, help="simulated days to advance")
    parser.add_argument("--customers", type=int, default=DEFAULT_CUSTOMERS)
    parser.add_argument("--proposals-per-day", type=float, default=DEFAULT_PROPOSALS_PER_DAY)
    parser.add_argument(
        "--landing-path", help="UC volume path for the monthly files, e.g. /Volumes/c/s/v"
    )
    return parser


def volume_writer(landing_path: str):
    """Write files to a Unity Catalog volume through the Files API.

    The same code works inside a job and on a laptop (no FUSE mount needed).
    Docs: https://docs.databricks.com/aws/en/dev-tools/sdk-python#files-in-volumes
    """
    from databricks.sdk import WorkspaceClient

    files = WorkspaceClient().files
    root = landing_path.rstrip("/")

    def write(path: str, content: str) -> None:
        files.upload(f"{root}/{path}", io.BytesIO(content.encode("utf-8")), overwrite=True)
        print(f"wrote {root}/{path}")

    return write


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from generator import lakebase  # imported here so `--help` works without psycopg

    config = SimConfig(
        seed=args.seed,
        start_date=args.start_date,
        n_customers=args.customers,
        proposals_per_day=args.proposals_per_day,
    )
    with lakebase.connect(args.endpoint, args.database) as conn:
        if args.command == "ddl":
            lakebase.create_schema(conn, args.schema)
            print(f"schema {args.schema} ready")
        elif args.command == "simulate":
            lakebase.create_schema(conn, args.schema)
            writer = volume_writer(args.landing_path) if args.landing_path else None
            days = lakebase.run(conn, args.schema, config, args.days, writer)
            first, last = (days[0], days[-1]) if days else (None, None)
            print(json.dumps({"simulated_days": len(days), "first": str(first), "last": str(last)}))
            print(json.dumps(lakebase.counts(conn, args.schema)))
        elif args.command == "fingerprint":
            print(json.dumps(lakebase.fingerprint(conn, args.schema), sort_keys=True))
        elif args.command == "drop":
            if not args.schema.startswith("tmp_"):
                print("refusing to drop a schema that does not start with tmp_", file=sys.stderr)
                return 2
            lakebase.drop_schema(conn, args.schema)
            print(f"dropped {args.schema}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
