"""Entry point of the governance tasks of the Lakeflow Job.

    credit-governance setup --catalog credit_dev --governance-schema governanca \
        --bronze-schema bronze --silver-schema silver --gold-schema gold
    credit-governance tags  (same arguments)

``setup`` runs before the pipeline (the pipeline's masks and row filter call the
functions it creates): branch mapping, mask and filter functions, PII tags on the
tables that already exist and the ABAC policies of Bronze and Silver.
``tags`` runs after the pipeline, to tag the tables a first run has just created.

The SQL is built in ``policies`` (pure, unit tested); ``apply`` takes any callable
that runs one statement, so the same code runs in the job (``spark.sql``) and in the
test sandbox (the SQL warehouse).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass, field

from credit_lakehouse.governance import policies as P  # noqa: N812

Sql = Callable[[str], list]


@dataclass
class Layout:
    catalog: str
    governance: str
    bronze: str
    silver: str
    gold: str

    @property
    def masked_by_abac(self) -> list[str]:
        """Schemas that get the ABAC policies: Bronze and Silver, never the Gold.

        The Gold's ``dim_cliente`` has its own masks; a policy on the same column would
        be a second, conflicting mask (the docs say the query fails). In the test
        sandbox Silver and Gold share one schema, so only the Bronze gets them there.
        """
        return [s for s in dict.fromkeys([self.bronze, self.silver]) if s != self.gold]


@dataclass
class Report:
    identidade: str = ""
    funcoes: list[str] = field(default_factory=list)
    tags: list[str] = field(default_factory=list)
    politicas: list[str] = field(default_factory=list)


def job_identity(sql: Sql) -> str:
    return sql("SELECT current_user()")[0][0]


def setup_functions(sql: Sql, layout: Layout, identity: str, report: Report) -> None:
    c, g = layout.catalog, layout.governance
    sql(P.access_table_ddl(c, g))
    sql(P.access_rows_merge(c, g, identity))
    for build, name in (
        (P.mask_cpf_function, P.MASK_CPF),
        (P.mask_income_function, P.MASK_INCOME),
        (P.row_filter_function, P.ROW_FILTER),
    ):
        sql(build(c, g))
        report.funcoes.append(P.function_name(c, g, name))


def tag_pii(sql: Sql, layout: Layout, report: Report) -> None:
    schemas = list(dict.fromkeys([layout.bronze, layout.silver, layout.gold]))
    for schema, table, column, data_type in sql(P.pii_columns_query(layout.catalog, schemas)):
        pii = P.taggable(column, data_type)
        if pii is None:
            continue
        sql(P.tag_statement(layout.catalog, schema, table, pii))
        report.tags.append(f"{schema}.{table}.{column}={pii.tag_value}")


def abac(sql: Sql, layout: Layout, identity: str, report: Report) -> None:
    for schema in layout.masked_by_abac:
        for pii in P.PII_COLUMNS:
            sql(P.abac_policy(layout.catalog, schema, layout.governance, pii, identity))
            report.politicas.append(f"{schema}: mascara_pii_{pii.tag_value}")


def apply(sql: Sql, layout: Layout, step: str) -> Report:
    report = Report(identidade=job_identity(sql))
    if step == "setup":
        setup_functions(sql, layout, report.identidade, report)
        tag_pii(sql, layout, report)
        abac(sql, layout, report.identidade, report)
    elif step == "tags":
        tag_pii(sql, layout, report)
    else:
        raise ValueError(f"unknown step {step!r}")
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-governance")
    parser.add_argument("step", choices=("setup", "tags"))
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--governance-schema", required=True)
    parser.add_argument("--bronze-schema", required=True)
    parser.add_argument("--silver-schema", required=True)
    parser.add_argument("--gold-schema", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    layout = Layout(
        args.catalog,
        args.governance_schema,
        args.bronze_schema,
        args.silver_schema,
        args.gold_schema,
    )
    report = apply(lambda s: [list(r) for r in spark.sql(s).collect()], layout, args.step)
    print(json.dumps(report.__dict__, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
