"""Lakeflow pipeline, part 1: Bronze -> Silver (with the SCD type 2 customer history).

Read by the pipeline runtime, never imported by the wheel. Every rule lives in
``credit_lakehouse.silver`` (pure functions and schemas, unit tested); this file only
declares the datasets and how they connect.

Sources and why each dataset is a streaming table or a materialized view:

- Lakebase tables arrive in Bronze through MERGE (stage 1), so a plain stream over them
  would fail on the first update. The pipeline reads their **change data feed**
  (``readChangeFeed``) and keeps only the new image of each row (``insert`` and
  ``update_postimage``). AUTO CDC then applies those changes by key: SCD type 1 in the
  Silver tables and SCD type 2 in ``clientes_historico`` (ADR 0007), which
  ``gold.dim_cliente`` (pipelines/gold.py) reads to add the surrogate key (ADR 0008).
- Monthly files are small and arrive once a month, and deduplication needs to see the
  whole month at once: they are **materialized views** over the Bronze tables.

Quarantine (ADR 0006): each source with rules first lands in a private dataset where
the rules are *warn* expectations (metrics in the event log) and the broken rule names
go to ``motivo_quarentena``. Two published tables read from it: the clean one
(``motivo_quarentena IS NULL``) and ``<name>_quarentena`` (the rest).

Configuration (set by the bundle, resources/silver.pipeline.yml):
``credit.catalog``, ``credit.bronze_schema``, ``credit.silver_schema``, ``credit.gold_schema``.

Docs: https://docs.databricks.com/aws/en/ldp/developer/python-ref
      https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes
      https://docs.databricks.com/aws/en/ldp/expectation-patterns
"""

from pyspark import pipelines as dp
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F  # noqa: N812

from credit_lakehouse.silver import schemas as S  # noqa: N812
from credit_lakehouse.silver import transforms as T  # noqa: N812

CATALOG = spark.conf.get("credit.catalog")  # noqa: F821 (spark is provided by the runtime)
BRONZE = spark.conf.get("credit.bronze_schema")  # noqa: F821
SILVER = spark.conf.get("credit.silver_schema")  # noqa: F821
GOLD = spark.conf.get("credit.gold_schema")  # noqa: F821

CDF_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")


def bronze(table: str) -> str:
    return f"`{CATALOG}`.`{BRONZE}`.`{table}`"


def silver(table: str) -> str:
    return f"`{CATALOG}`.`{SILVER}`.`{table}`"


def gold(table: str) -> str:
    return f"`{CATALOG}`.`{GOLD}`.`{table}`"


def cols(spec: S.TableSpec, skip: tuple[str, ...] = ()) -> list[tuple[str, str]]:
    return [(c.name, c.type) for c in spec.columns if c.name not in skip]


def changes(table: str):
    """New image of every row inserted or updated in a Bronze table, as a stream.

    Without ``startingVersion`` the first run emits the whole current table as
    ``insert`` rows and then follows the commits, which is what a new pipeline needs.
    """
    return (
        spark.readStream.option("readChangeFeed", "true")  # noqa: F821
        .table(bronze(table))
        .where(F.col("_change_type").isin("insert", "update_postimage"))
        .drop(*CDF_COLUMNS)
    )


def with_reason(df, rules: dict[str, str]):
    return df.withColumn(
        "motivo_quarentena", T.quarantine_reason({k: F.expr(v) for k, v in rules.items()})
    )


def scd1_table(spec: S.TableSpec, keys: list[str], source: str) -> None:
    """Silver table holding the latest version of each key (SCD type 1)."""
    dp.create_streaming_table(
        name=silver(spec.name),
        comment=spec.comment,
        schema=spec.ddl(),
        expect_all={f"{k}_presente": f"{k} IS NOT NULL" for k in keys},
    )
    dp.create_auto_cdc_flow(
        target=silver(spec.name),
        source=source,
        keys=keys,
        sequence_by=F.col("updated_at"),
        stored_as_scd_type=1,
        name=f"auto_cdc_{spec.name}",
    )


# --- Entities without quarantine rules: change feed -> SCD type 1 -------------------


def plain_entity(spec: S.TableSpec, keys: list[str]) -> None:
    view = f"{spec.name}_mudancas"

    @dp.temporary_view(name=view, comment=f"Change feed of Bronze {spec.name}")
    def _changes():
        return T.conform(changes(spec.name), cols(spec))

    scd1_table(spec, keys, view)


plain_entity(S.PROPOSTAS, ["proposta_id"])
plain_entity(S.CONTRATOS, ["contrato_id"])
plain_entity(S.PARCELAS, ["contrato_id", "numero_parcela"])
plain_entity(S.EVENTOS_COBRANCA, ["evento_id"])


# --- clientes: CPF/CNPJ, quarantine, SCD type 1 and SCD type 2 ----------------------

CLIENTES_RULES = {"documento_valido": "documento_valido"}


@dp.table(
    name="clientes_validados",
    private=True,
    comment="Every customer change with the CPF/CNPJ standardized and the rule results",
)
@dp.expect_all(CLIENTES_RULES)
def clientes_validados():
    df = changes("clientes").withColumn("cpf_cnpj_origem", F.col("cpf_cnpj"))
    df = df.withColumn("cpf_cnpj", T.only_digits(F.col("cpf_cnpj_origem")))
    df = df.withColumn("documento_com_mascara", F.col("cpf_cnpj") != F.col("cpf_cnpj_origem"))
    df = df.withColumn(
        "documento_valido", T.is_valid_document(F.col("tipo_pessoa"), F.col("cpf_cnpj"))
    )
    return with_reason(df, CLIENTES_RULES)


@dp.table(
    name=silver(S.CLIENTES_QUARENTENA.name),
    comment=S.CLIENTES_QUARENTENA.comment,
    schema=S.CLIENTES_QUARENTENA.ddl(),
)
def clientes_quarentena():
    return T.conform(
        spark.readStream.table("clientes_validados").where("motivo_quarentena IS NOT NULL"),  # noqa: F821
        cols(S.CLIENTES_QUARENTENA),
    )


@dp.temporary_view(name="clientes_validos", comment="Customer changes that passed every rule")
def clientes_validos():
    valid = spark.readStream.table("clientes_validados").where("motivo_quarentena IS NULL")  # noqa: F821
    return T.conform(valid, cols(S.CLIENTES))


scd1_table(S.CLIENTES, ["cliente_id"], "clientes_validos")

# History only for what matters to the business: a change in another column (name,
# document, timestamps) updates the current version in place instead of opening one.
HISTORY_COLUMNS = ["renda_mensal", "segmento", "agencia"]

dp.create_streaming_table(
    name=silver(S.CLIENTES_HISTORICO.name),
    comment=S.CLIENTES_HISTORICO.comment,
    schema=S.CLIENTES_HISTORICO.ddl(),
)
dp.create_auto_cdc_flow(
    target=silver(S.CLIENTES_HISTORICO.name),
    source="clientes_validos",
    keys=["cliente_id"],
    sequence_by=F.col("updated_at"),  # resolves changes that arrive out of order
    column_list=[c for c, _ in cols(S.CLIENTES_HISTORICO, skip=("__START_AT", "__END_AT"))],
    stored_as_scd_type=2,
    track_history_column_list=HISTORY_COLUMNS,
    name="auto_cdc_clientes_historico",
)


# --- pagamentos: orphan payments and late postings ----------------------------------

PAGAMENTOS_RULES = {"contrato_existe": "contrato_existe"}


@dp.table(
    name="pagamentos_validados",
    private=True,
    comment="Every payment with the contract lookup and the late-posting flag",
)
@dp.expect_all(PAGAMENTOS_RULES)
def pagamentos_validados():
    # Stream-static join: each micro-batch of payments looks up the current Bronze
    # contracts. The job extracts contracts before payments, so a payment's contract is
    # already in Bronze when the payment is processed; only orphans miss it.
    contratos = (
        spark.read.table(bronze("contratos"))  # noqa: F821
        .select("contrato_id")
        .distinct()
        .withColumn("contrato_existe", F.lit(True))
    )
    df = changes("pagamentos").join(F.broadcast(contratos), "contrato_id", "left")
    df = df.withColumn("contrato_existe", F.coalesce("contrato_existe", F.lit(False)))
    late = T.posted_after_month_close(F.col("data_pagamento"), F.col("created_at"))
    df = df.withColumn("chegou_apos_fechamento", late).withColumn(
        "mes_reprocessar", F.when(late, F.trunc("data_pagamento", "month"))
    )
    return with_reason(df, PAGAMENTOS_RULES)


@dp.table(
    name=silver(S.PAGAMENTOS_QUARENTENA.name),
    comment=S.PAGAMENTOS_QUARENTENA.comment,
    schema=S.PAGAMENTOS_QUARENTENA.ddl(),
)
def pagamentos_quarentena():
    return T.conform(
        spark.readStream.table("pagamentos_validados").where("motivo_quarentena IS NOT NULL"),  # noqa: F821
        cols(S.PAGAMENTOS_QUARENTENA),
    )


@dp.temporary_view(name="pagamentos_validos", comment="Payments whose contract exists")
def pagamentos_validos():
    valid = spark.readStream.table("pagamentos_validados").where("motivo_quarentena IS NULL")  # noqa: F821
    return T.conform(valid, cols(S.PAGAMENTOS))


scd1_table(S.PAGAMENTOS, ["pagamento_id"], "pagamentos_validos")


# --- monthly files: materialized views ------------------------------------------------

BUREAU_BRONZE = (
    "cliente_id BIGINT, cpf_cnpj STRING, data_referencia STRING, score INT, "
    "qtd_consultas_90d INT, possui_restricao STRING, _rescued_data STRING, "
    "_arquivo_origem STRING, _ingestao_em TIMESTAMP"
)
SCR_BRONZE = (
    "cliente_id BIGINT, cpf_cnpj STRING, mes_referencia STRING, "
    "carteira_instituicao DECIMAL(14,2), vencido_instituicao DECIMAL(14,2), "
    "dias_atraso_max INT, carteira_outras_instituicoes DECIMAL(14,2), qtd_instituicoes INT, "
    "_rescued_data STRING, _arquivo_origem STRING, _ingestao_em TIMESTAMP"
)


def bronze_file(table: str, empty_schema: str):
    """The Bronze table of a monthly file, or an empty one before the first month closes."""
    # spark.catalog.tableExists is not allowed inside a pipeline (py4j allowlist, seen
    # on 2026-12-20). The read is analyzed right away there, so a missing table raises
    # here; .columns covers runtimes where the read is lazy.
    try:
        df = spark.read.table(bronze(table))  # noqa: F821
        df.columns  # noqa: B018
    except AnalysisException:
        return spark.createDataFrame([], empty_schema)  # noqa: F821
    return df


def month_of_file(path_col: str = "_arquivo_origem"):
    return F.regexp_extract(F.col(path_col), r"(\d{4}-\d{2})\.csv$", 1)


DEDUPE_ORDER = [F.col("_ingestao_em"), F.col("_arquivo_origem")]
BUREAU_RULES = {"data_referencia_valida": "data_referencia IS NOT NULL"}


@dp.materialized_view(
    name="bureau_mensal_preparado",
    private=True,
    comment="Bureau rows deduplicated by customer and month, with the date parsed",
)
@dp.expect_all(BUREAU_RULES)
def bureau_mensal_preparado():
    df = bronze_file("bureau_mensal", BUREAU_BRONZE).withColumn("mes_referencia", month_of_file())
    df = T.dedupe_latest(df, ["cliente_id", "mes_referencia"], DEDUPE_ORDER)
    df = (
        df.withColumn("data_referencia_texto", F.col("data_referencia"))
        .withColumn("data_referencia", T.parse_date_any(F.col("data_referencia_texto")))
        .withColumn("cpf_cnpj", T.only_digits(F.col("cpf_cnpj")))
        .withColumn("possui_restricao", F.col("possui_restricao") == "S")
    )
    return with_reason(df, BUREAU_RULES)


@dp.materialized_view(
    name=silver(S.BUREAU_MENSAL.name),
    comment=S.BUREAU_MENSAL.comment,
    schema=S.BUREAU_MENSAL.ddl(),
)
def bureau_mensal():
    df = spark.read.table("bureau_mensal_preparado").where("motivo_quarentena IS NULL")  # noqa: F821
    return T.conform(df, cols(S.BUREAU_MENSAL))


@dp.materialized_view(
    name=silver(S.BUREAU_MENSAL_QUARENTENA.name),
    comment=S.BUREAU_MENSAL_QUARENTENA.comment,
    schema=S.BUREAU_MENSAL_QUARENTENA.ddl(),
)
def bureau_mensal_quarentena():
    df = spark.read.table("bureau_mensal_preparado").where("motivo_quarentena IS NOT NULL")  # noqa: F821
    return T.conform(df, cols(S.BUREAU_MENSAL_QUARENTENA))


SCR_RULES = {"sem_dados_resgatados": "_rescued_data IS NULL"}


@dp.materialized_view(
    name="scr_mercado_mensal_preparado",
    private=True,
    comment="SCR rows deduplicated by customer and month, the new column typed",
)
@dp.expect_all(SCR_RULES)
def scr_mercado_mensal_preparado():
    df = bronze_file("scr_mercado_mensal", SCR_BRONZE)
    if "limite_credito_mercado" not in df.columns:  # files before 2024-03 lack it
        df = df.withColumn("limite_credito_mercado", F.lit(None).cast("string"))
    # Auto Loader added the new column as text (CSV); a value that is not a number
    # becomes null here instead of failing the refresh.
    df = df.withColumn(
        "limite_credito_mercado", F.expr("try_cast(limite_credito_mercado AS DECIMAL(14,2))")
    )
    df = T.dedupe_latest(df, ["cliente_id", "mes_referencia"], DEDUPE_ORDER)
    df = df.withColumn("cpf_cnpj", T.only_digits(F.col("cpf_cnpj")))
    return with_reason(df, SCR_RULES)


@dp.materialized_view(
    name=silver(S.SCR_MERCADO_MENSAL.name),
    comment=S.SCR_MERCADO_MENSAL.comment,
    schema=S.SCR_MERCADO_MENSAL.ddl(),
)
def scr_mercado_mensal():
    df = spark.read.table("scr_mercado_mensal_preparado").where("motivo_quarentena IS NULL")  # noqa: F821
    return T.conform(df, cols(S.SCR_MERCADO_MENSAL))


@dp.materialized_view(
    name=silver(S.SCR_MERCADO_MENSAL_QUARENTENA.name),
    comment=S.SCR_MERCADO_MENSAL_QUARENTENA.comment,
    schema=S.SCR_MERCADO_MENSAL_QUARENTENA.ddl(),
)
def scr_mercado_mensal_quarentena():
    df = spark.read.table("scr_mercado_mensal_preparado").where("motivo_quarentena IS NOT NULL")  # noqa: F821
    return T.conform(df, cols(S.SCR_MERCADO_MENSAL_QUARENTENA))
