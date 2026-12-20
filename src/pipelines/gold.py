"""Lakeflow pipeline, part 2: Silver -> Gold dimensions and the payments fact.

Same pipeline as ``silver.py`` (two source files, one graph): these datasets read the
Silver tables published there, and the engine orders the refresh by the dependencies.
All of them are **materialized views**: pure functions of the current Silver, which
the engine refreshes (incrementally when it can) after the Silver changes.

The monthly portfolio fact, the data products and the reconciliation are not here:
they are rewritten month by month with MERGE by the ``gold_incremental`` task, which
runs after this pipeline (ADR 0008).

Configuration (set by the bundle): ``credit.catalog``, ``credit.silver_schema``,
``credit.gold_schema``.

Docs: https://docs.databricks.com/aws/en/ldp/developer/python-ref
"""

from pyspark import pipelines as dp

from credit_lakehouse.gold import catalog as C  # noqa: N812
from credit_lakehouse.gold import schemas as G  # noqa: N812
from credit_lakehouse.gold import transforms as GT  # noqa: N812
from credit_lakehouse.silver.transforms import conform

CATALOG = spark.conf.get("credit.catalog")  # noqa: F821 (spark is provided by the runtime)
SILVER = spark.conf.get("credit.silver_schema")  # noqa: F821
GOLD = spark.conf.get("credit.gold_schema")  # noqa: F821


def silver(table: str) -> str:
    return f"`{CATALOG}`.`{SILVER}`.`{table}`"


def gold(table: str) -> str:
    return f"`{CATALOG}`.`{GOLD}`.`{table}`"


def cols(spec) -> list[tuple[str, str]]:
    return [(c.name, c.type) for c in spec.columns]


def read(name: str):
    return spark.read.table(name)  # noqa: F821


@dp.materialized_view(
    name=gold(G.DIM_CLIENTE.name), comment=G.DIM_CLIENTE.comment, schema=G.DIM_CLIENTE.ddl()
)
def dim_cliente():
    versions = GT.customer_versions(read(silver("clientes_historico")))
    unknown = GT.unknown_row(
        spark,  # noqa: F821
        G.DIM_CLIENTE,
        {"sk_cliente": C.UNKNOWN_KEY, "nome": "Desconhecido", "segmento": "DESCONHECIDO"},
    )
    return conform(versions, cols(G.DIM_CLIENTE)).unionByName(unknown)


@dp.materialized_view(
    name=gold(G.DIM_PRODUTO.name), comment=G.DIM_PRODUTO.comment, schema=G.DIM_PRODUTO.ddl()
)
def dim_produto():
    rows = [
        (p.sk_produto, p.produto, p.nome_produto, p.tipo_pessoa, p.modalidade) for p in C.PRODUCTS
    ]
    known = spark.createDataFrame(  # noqa: F821
        rows, ", ".join(f"{c.name} {c.type}" for c in G.DIM_PRODUTO.columns)
    )
    unknown = GT.unknown_row(
        spark,  # noqa: F821
        G.DIM_PRODUTO,
        {"sk_produto": C.UNKNOWN_KEY, "produto": "DESCONHECIDO", "nome_produto": "Desconhecido"},
    )
    return known.unionByName(unknown)


@dp.materialized_view(
    name=gold(G.DIM_TEMPO.name), comment=G.DIM_TEMPO.comment, schema=G.DIM_TEMPO.ddl()
)
def dim_tempo():
    days = GT.calendar_days(read(silver("contratos")), read(silver("parcelas")))
    return conform(days, cols(G.DIM_TEMPO))


@dp.materialized_view(
    name=gold(G.DIM_SAFRA.name), comment=G.DIM_SAFRA.comment, schema=G.DIM_SAFRA.ddl()
)
def dim_safra():
    known = conform(GT.vintages(read(silver("contratos"))), cols(G.DIM_SAFRA))
    unknown = GT.unknown_row(
        spark,  # noqa: F821
        G.DIM_SAFRA,
        {"sk_safra": C.UNKNOWN_KEY, "safra": "DESCONHECIDA"},
    )
    return known.unionByName(unknown)


@dp.materialized_view(
    name=gold(G.FCT_PAGAMENTOS.name),
    comment=G.FCT_PAGAMENTOS.comment,
    schema=G.FCT_PAGAMENTOS.ddl(),
)
def fct_pagamentos():
    df = GT.payments_fact(
        read(silver("pagamentos")),
        read(silver("contratos")),
        read(silver("parcelas")),
        read(gold(G.DIM_CLIENTE.name)),
        read(gold(G.DIM_PRODUTO.name)),
    )
    return conform(df, cols(G.FCT_PAGAMENTOS))
