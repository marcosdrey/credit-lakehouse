"""Static reference data of the Gold layer: products, delinquency bands and risk stages.

Pure Python (no Spark), so the unit tests check it against the generator's rules
(``tests/unit/test_gold_catalog.py``): if a product or a band changes there, the test
fails here instead of the dimension silently drifting.
"""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from decimal import Decimal
from importlib import resources

UNKNOWN_KEY = -1


@dataclass(frozen=True)
class ProductRow:
    sk_produto: int
    produto: str
    nome_produto: str
    tipo_pessoa: str
    modalidade: str


# Surrogate keys are fixed here, so they never change between environments or runs.
PRODUCTS: tuple[ProductRow, ...] = (
    ProductRow(1, "CREDITO_PESSOAL", "Crédito pessoal", "PF", "Sem garantia"),
    ProductRow(2, "CONSIGNADO", "Consignado", "PF", "Desconto em folha"),
    ProductRow(3, "VEICULO", "Financiamento de veículo", "PF", "Com garantia"),
    ProductRow(4, "CAPITAL_GIRO", "Capital de giro", "PJ", "Empresarial"),
)

# Rule 7 bands and rule 9 stages (didactic, inspired by CMN Resolution 4,966).
DELINQUENCY_BANDS = ("EM_DIA", "1-30", "31-60", "61-90", "90+")


def delinquency_band_sql(days: str) -> str:
    """SQL CASE with the same thresholds as ``generator.rules.delinquency_band``."""
    return (
        f"CASE WHEN {days} <= 0 THEN 'EM_DIA' WHEN {days} <= 30 THEN '1-30' "
        f"WHEN {days} <= 60 THEN '31-60' WHEN {days} <= 90 THEN '61-90' ELSE '90+' END"
    )


def risk_stage_sql(days: str) -> str:
    """SQL CASE with the same thresholds as ``generator.rules.risk_stage``."""
    return f"CASE WHEN {days} <= 30 THEN 1 WHEN {days} <= 90 THEN 2 ELSE 3 END"


@dataclass(frozen=True)
class RiskParameter:
    faixa_atraso: str
    estagio_risco: int
    pd: Decimal
    lgd: Decimal
    descricao: str


def risk_parameters() -> list[RiskParameter]:
    """PD and LGD per delinquency band, read from the versioned CSV in this package.

    Didactic numbers, not a risk model: they live in a data file (and in the table
    ``gold.parametros_risco``) so they can change without touching the code.
    """
    text = resources.files(__package__).joinpath("parametros_risco.csv").read_text("utf-8")
    return [
        RiskParameter(
            faixa_atraso=r["faixa_atraso"],
            estagio_risco=int(r["estagio_risco"]),
            pd=Decimal(r["pd"]),
            lgd=Decimal(r["lgd"]),
            descricao=r["descricao"],
        )
        for r in csv.DictReader(io.StringIO(text))
    ]
