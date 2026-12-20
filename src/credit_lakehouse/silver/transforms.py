"""Pure cleaning functions of the Silver layer (rule 12 of the generator).

Everything here uses only native Spark functions (no Python UDF), so the work stays
in the JVM/Photon and the functions run the same in a Lakeflow pipeline, in a job and
in a Databricks Connect test. The pipeline definition (``pipelines/silver.py``) only
wires these functions to the datasets.

Docs: https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812

# --- CPF / CNPJ --------------------------------------------------------------------

CPF_WEIGHTS_1 = list(range(10, 1, -1))  # 10..2 over the first 9 digits
CPF_WEIGHTS_2 = list(range(11, 1, -1))  # 11..2 over the first 10 digits
CNPJ_WEIGHTS_1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
CNPJ_WEIGHTS_2 = [6, *CNPJ_WEIGHTS_1]


def only_digits(col: Column) -> Column:
    """'123.456.789-09' -> '12345678909' (removes the mask)."""
    return F.regexp_replace(col, r"[^0-9]", "")


def _digit(digits: Column, position: int) -> Column:
    """The digit at ``position`` (1-based) as an integer."""
    return F.substring(digits, position, 1).cast("int")


def _check_digit(digits: Column, weights: list[int]) -> Column:
    """Modulo 11 check digit: rest = sum(d_i * w_i) % 11; 0 if rest < 2, else 11 - rest."""
    weighted = reduce(
        lambda acc, c: acc + c,
        [_digit(digits, i + 1) * w for i, w in enumerate(weights)],
    )
    rest = weighted % 11
    return F.when(rest < 2, F.lit(0)).otherwise(11 - rest)


def _all_same_digit(digits: Column) -> Column:
    """'11111111111' passes the arithmetic but is invalid by convention."""
    return F.regexp_like(digits, F.lit(r"^(\d)\1*$"))


def is_valid_cpf(digits: Column) -> Column:
    """True when an 11-digit string has both CPF check digits right."""
    return (
        (F.length(digits) == 11)
        & ~_all_same_digit(digits)
        & (_check_digit(digits, CPF_WEIGHTS_1) == _digit(digits, 10))
        & (_check_digit(digits, CPF_WEIGHTS_2) == _digit(digits, 11))
    )


def is_valid_cnpj(digits: Column) -> Column:
    """True when a 14-digit string has both CNPJ check digits right."""
    return (
        (F.length(digits) == 14)
        & ~_all_same_digit(digits)
        & (_check_digit(digits, CNPJ_WEIGHTS_1) == _digit(digits, 13))
        & (_check_digit(digits, CNPJ_WEIGHTS_2) == _digit(digits, 14))
    )


def is_valid_document(tipo_pessoa: Column, digits: Column) -> Column:
    """CPF for PF, CNPJ for PJ. Never null: a null document is simply invalid."""
    valid = F.when(tipo_pessoa == "PF", is_valid_cpf(digits)).when(
        tipo_pessoa == "PJ", is_valid_cnpj(digits)
    )
    return F.coalesce(valid, F.lit(False))


# --- Dates in two formats ----------------------------------------------------------

DATE_FORMATS = ("yyyy-MM-dd", "dd/MM/yyyy")


def parse_date_any(text: Column) -> Column:
    """First format that parses wins; null when none does (e.g. '2024-02-32').

    ``try_to_date`` returns null instead of raising, which matters with ANSI mode on
    (the default on serverless): ``to_date`` would fail the whole query.
    """
    return F.coalesce(*[F.try_to_date(text, fmt) for fmt in DATE_FORMATS])


# --- Duplicates --------------------------------------------------------------------


def dedupe_latest(df: DataFrame, keys: list[str], order_by: list[Column]) -> DataFrame:
    """Keep one row per natural key: the first by ``order_by`` (window + row_number)."""
    w = Window.partitionBy(*keys).orderBy(*order_by)
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --- Quarantine reasons ------------------------------------------------------------


def quarantine_reason(rules: dict[str, Column]) -> Column:
    """Comma-separated names of the rules a row breaks; null when it breaks none.

    ``rules`` maps a rule name to the condition a *valid* row satisfies. A null
    condition counts as broken (coalesce to false), the same as an expectation.
    """
    failed = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    reason = F.concat_ws(",", *failed)
    return F.when(reason == "", F.lit(None).cast("string")).otherwise(reason)


# --- Declared schema -----------------------------------------------------------------


def conform(df: DataFrame, columns: list[tuple[str, str]]) -> DataFrame:
    """Select exactly ``columns`` [(name, type)], in order, cast to the declared type."""
    return df.select(*[F.col(f"`{name}`").cast(type_).alias(name) for name, type_ in columns])


# --- Payments ----------------------------------------------------------------------


def posted_after_month_close(data_pagamento: Column, created_at: Column) -> Column:
    """The payment reached the core in a later month than the one it belongs to."""
    return F.trunc(created_at.cast("date"), "month") > F.trunc(data_pagamento, "month")
