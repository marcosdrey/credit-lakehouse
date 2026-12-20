"""Silver cleaning functions, run on real Spark through Databricks Connect (serverless).

Skipped when there are no Databricks credentials (DATABRICKS_CONFIG_PROFILE locally,
DATABRICKS_HOST + client id/secret in CI). The expected values come from the
generator's pure-Python implementation, so both sides must agree.
"""

from __future__ import annotations

import os
import random
from datetime import date, datetime

import pytest

from generator.documents import (
    format_cnpj,
    format_cpf,
    generate_cnpj,
    generate_cpf,
    is_valid_cnpj,
    is_valid_cpf,
)

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    if not (os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST")):
        pytest.skip("needs Databricks credentials for Databricks Connect")
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless(True).getOrCreate()


def _documents() -> list[tuple[str, str]]:
    """(tipo_pessoa, stored document): valid, masked, broken and edge cases."""
    rng = random.Random(7)
    rows = []
    for _ in range(40):
        cpf, cnpj = generate_cpf(rng), generate_cnpj(rng)
        rows += [("PF", cpf), ("PF", format_cpf(cpf)), ("PJ", cnpj), ("PJ", format_cnpj(cnpj))]
        bad_cpf = cpf[:10] + str((int(cpf[10]) + 1) % 10)  # last check digit wrong
        bad_cnpj = cnpj[:12] + str((int(cnpj[12]) + 1) % 10) + cnpj[13]  # first one wrong
        rows += [("PF", bad_cpf), ("PJ", bad_cnpj)]
    rows += [
        ("PF", "11111111111"),  # passes the arithmetic, invalid by convention
        ("PF", "123"),  # too short
        ("PF", cpf + "0"),  # too long
        ("PJ", cpf),  # a CPF where a CNPJ was expected
        ("PF", cnpj),  # and the opposite
        ("PF", None),
        ("XX", cpf),  # unknown person type
    ]
    return rows


def _python_says(tipo: str, doc: str | None) -> bool:
    if doc is None:
        return False
    if tipo == "PF":
        return is_valid_cpf(doc)
    if tipo == "PJ":
        return is_valid_cnpj(doc)
    return False


def test_document_validation_matches_the_reference_implementation(spark):
    from pyspark.sql import functions as F  # noqa: N812

    from credit_lakehouse.silver import transforms as T  # noqa: N812

    rows = _documents()
    df = spark.createDataFrame(rows, "tipo STRING, doc STRING")
    out = df.select(
        "tipo",
        "doc",
        T.only_digits(F.col("doc")).alias("digits"),
        T.is_valid_document(F.col("tipo"), T.only_digits(F.col("doc"))).alias("ok"),
    ).collect()
    assert len(out) == len(rows)
    for r in out:
        assert r["ok"] is _python_says(r["tipo"], r["doc"]), (r["tipo"], r["doc"])
        if r["doc"] is not None:
            assert r["digits"] == "".join(c for c in r["doc"] if c.isdigit())


def test_dates_in_both_formats_and_broken_ones(spark):
    from pyspark.sql import functions as F  # noqa: N812

    from credit_lakehouse.silver.transforms import parse_date_any

    df = spark.createDataFrame(
        [("2024-02-29",), ("29/02/2024",), ("2024-02-32",), ("31/02/2024",), ("",), (None,)],
        "t STRING",
    )
    got = [r["d"] for r in df.select(parse_date_any(F.col("t")).alias("d")).collect()]
    assert got == [date(2024, 2, 29), date(2024, 2, 29), None, None, None, None]


def test_dedupe_keeps_the_first_row_per_key(spark):
    from pyspark.sql import functions as F  # noqa: N812

    from credit_lakehouse.silver.transforms import dedupe_latest

    df = spark.createDataFrame(
        [
            (1, "2024-01", 1, "a"),
            (1, "2024-01", 2, "b"),
            (1, "2024-02", 3, "c"),
            (2, "2024-01", 4, "d"),
        ],
        "cliente_id INT, mes STRING, ordem INT, v STRING",
    )
    out = dedupe_latest(df, ["cliente_id", "mes"], [F.col("ordem")])
    assert sorted(r["v"] for r in out.collect()) == ["a", "c", "d"]


def test_quarantine_reason_lists_broken_rules_and_treats_null_as_broken(spark):
    from pyspark.sql import functions as F  # noqa: N812

    from credit_lakehouse.silver.transforms import quarantine_reason

    df = spark.createDataFrame(
        [(1, True), (-1, True), (-1, False), (None, True)], "x INT, flag BOOLEAN"
    )
    reason = quarantine_reason({"x_positivo": F.col("x") > 0, "flag_ligada": F.col("flag")})
    got = [r["m"] for r in df.select(reason.alias("m")).collect()]
    assert got == [None, "x_positivo", "x_positivo,flag_ligada", "x_positivo"]


def test_late_posting_flag(spark):
    from pyspark.sql import functions as F  # noqa: N812

    from credit_lakehouse.silver.transforms import posted_after_month_close

    df = spark.createDataFrame(
        [
            (date(2024, 1, 30), datetime(2024, 1, 30, 10)),  # same day
            (date(2024, 1, 30), datetime(2024, 2, 2, 9)),  # posted next month: late
            (date(2023, 12, 31), datetime(2024, 1, 1, 0)),  # crosses the year: late
        ],
        "data_pagamento DATE, created_at TIMESTAMP",
    )
    flag = posted_after_month_close(F.col("data_pagamento"), F.col("created_at"))
    assert [r["f"] for r in df.select(flag.alias("f")).collect()] == [False, True, True]


def test_conform_casts_and_orders_columns(spark):
    from credit_lakehouse.silver.transforms import conform

    df = spark.createDataFrame([("10.5", 1, "x")], "valor STRING, id BIGINT, extra STRING")
    out = conform(df, [("id", "INT"), ("valor", "DECIMAL(14,2)")])
    assert out.columns == ["id", "valor"]
    assert [f.dataType.simpleString() for f in out.schema.fields] == ["int", "decimal(14,2)"]
