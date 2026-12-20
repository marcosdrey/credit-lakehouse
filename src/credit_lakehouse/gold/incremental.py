"""The gold_incremental task: rewrite only the affected months of the monthly Gold tables.

One run:

1. ``parametros_risco`` <- the versioned CSV (MERGE by band);
2. cutoff = the last simulated day the Silver knows (largest ``updated_at``);
3. affected months = closed months not processed yet + the ``mes_reprocessar`` of every
   payment that reached Silver after the watermark (a payment posted after the close);
4. for those months only: ``fct_carteira_mensal``, the three products and the
   reconciliation, each with one MERGE that updates changed rows, inserts new ones and
   deletes rows of those months that no longer exist (``WHEN NOT MATCHED BY SOURCE``);
5. only then move the watermark.

A failed run that is retried or repaired recomputes the same months (the watermark did
not move) and the MERGE makes the repetition harmless: nothing is duplicated.

Docs: https://docs.databricks.com/aws/en/delta/merge
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812

from credit_lakehouse.gold import catalog
from credit_lakehouse.gold import schemas as G  # noqa: N812
from credit_lakehouse.gold import transforms as T  # noqa: N812
from credit_lakehouse.silver.schemas import TableSpec
from credit_lakehouse.silver.transforms import conform

WATERMARK_KEY = "pagamentos"
FAIL_POINTS = ("nenhum", "fct_carteira_mensal")


@dataclass
class GoldRun:
    data_corte: str | None = None
    meses_novos: list[str] = field(default_factory=list)
    meses_reprocessados: list[str] = field(default_factory=list)
    linhas: dict[str, int] = field(default_factory=dict)


def quote(*parts: str) -> str:
    return ".".join(f"`{p.replace('`', '``')}`" for p in parts)


def ensure_table(spark, name: str, spec: TableSpec) -> None:
    comment = spec.comment.replace("'", "\\'")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} ({spec.ddl()}) COMMENT '{comment}'")


def merge_statement(
    target: str,
    source_view: str,
    spec: TableSpec,
    keys: tuple[str, ...],
    delete_condition: str | None,
) -> str:
    """MERGE by ``keys``; updates only rows whose values changed.

    ``delete_condition`` (e.g. ``t.mes_referencia IN ('2024-01')``) limits which target
    rows without a source row are deleted: only those of the months being rewritten.
    """
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    values = [c.name for c in spec.columns if c.name not in keys and c.name != "_processado_em"]
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in values)
    sql = (
        f"MERGE INTO {target} AS t USING {source_view} AS s ON {on} "
        f"WHEN MATCHED AND ({changed}) THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    if delete_condition:
        sql += f" WHEN NOT MATCHED BY SOURCE AND {delete_condition} THEN DELETE"
    return sql


def plain_schema(spec: TableSpec) -> str:
    """'a INT, b STRING' (no comments), as createDataFrame expects."""
    return ", ".join(f"`{c.name}` {c.type}" for c in spec.columns)


def months_condition(months: list[str]) -> str:
    listed = ", ".join(f"'{m}'" for m in months)
    return f"t.mes_referencia IN ({listed})"


class GoldWriter:
    def __init__(self, spark, catalog_name: str, silver_schema: str, gold_schema: str):
        self.spark = spark
        self.catalog = catalog_name
        self.silver_schema = silver_schema
        self.gold_schema = gold_schema

    def silver(self, table: str) -> DataFrame:
        return self.spark.read.table(quote(self.catalog, self.silver_schema, table))

    def gold_name(self, table: str) -> str:
        return quote(self.catalog, self.gold_schema, table)

    def gold(self, table: str) -> DataFrame:
        return self.spark.read.table(self.gold_name(table))

    def merge(
        self,
        df: DataFrame,
        spec: TableSpec,
        keys: tuple[str, ...],
        delete_condition: str | None,
    ) -> int:
        target = self.gold_name(spec.name)
        ensure_table(self.spark, target, spec)
        if "_processado_em" in spec.column_names:
            df = df.withColumn("_processado_em", F.current_timestamp())
        view = f"_src_{spec.name}"
        conform(df, [(c.name, c.type) for c in spec.columns]).createOrReplaceTempView(view)
        self.spark.sql(merge_statement(target, view, spec, keys, delete_condition))
        return self.spark.table(view).count()

    # --- steps -------------------------------------------------------------------------

    def risk_parameters(self) -> int:
        rows = [asdict(p) for p in catalog.risk_parameters()]
        df = self.spark.createDataFrame(rows, plain_schema(G.PARAMETROS_RISCO))
        return self.merge(df, G.PARAMETROS_RISCO, ("faixa_atraso",), "true")

    def cutoff(self) -> date | None:
        """Last simulated day seen by the Silver (the clock lives in the core, not here)."""
        row = (
            self.silver("parcelas")
            .select(F.max(F.to_date("updated_at")).alias("d"))
            .unionByName(self.silver("contratos").select(F.max(F.to_date("updated_at")).alias("d")))
            .agg(F.max("d").alias("d"))
            .first()
        )
        return row["d"] if row else None

    def first_month(self) -> date | None:
        row = self.silver("contratos").agg(F.min("data_origem").alias("d")).first()
        return row["d"] if row else None

    def watermark(self) -> tuple[datetime | None, str | None]:
        ensure_table(self.spark, self.gold_name(G.CONTROLE_GOLD.name), G.CONTROLE_GOLD)
        row = (
            self.gold(G.CONTROLE_GOLD.name)
            .where(F.col("chave") == WATERMARK_KEY)
            .select("marca_dagua", "ultimo_mes_fechado")
            .first()
        )
        return (row["marca_dagua"], row["ultimo_mes_fechado"]) if row else (None, None)

    def late_months(self, watermark: datetime | None) -> tuple[list[str], datetime | None]:
        """Months to redo because of payments that arrived after the watermark."""
        pagamentos = self.silver("pagamentos")
        new = (
            pagamentos
            if watermark is None
            else pagamentos.where(F.col("_ingestao_em") > F.lit(watermark))
        )
        months = [
            r["m"]
            for r in new.where(F.col("mes_reprocessar").isNotNull())
            .select(F.date_format("mes_reprocessar", "yyyy-MM").alias("m"))
            .distinct()
            .collect()
        ]
        top = pagamentos.agg(F.max("_ingestao_em").alias("w")).first()
        return sorted(months), (top["w"] if top else None)

    def save_watermark(self, mark: datetime | None, last_month: str | None) -> None:
        df = self.spark.createDataFrame(
            [(WATERMARK_KEY, mark, last_month, datetime.now())],
            "chave STRING, marca_dagua TIMESTAMP, ultimo_mes_fechado STRING, "
            "atualizado_em TIMESTAMP",
        )
        self.merge(df, G.CONTROLE_GOLD, ("chave",), None)


def plan_months(
    closed: list[str], last_processed: str | None, late: list[str], recompute_all: bool
) -> tuple[list[str], list[str]]:
    """(new months, reprocessed months): pure, unit tested."""
    if recompute_all:
        return closed, []
    new = [m for m in closed if last_processed is None or m > last_processed]
    redo = sorted({m for m in late if m in closed and m not in new})
    return new, redo


def run(
    spark,
    catalog_name: str,
    silver_schema: str,
    gold_schema: str,
    recompute_all: bool = False,
    fail_after: str = "nenhum",
) -> GoldRun:
    if fail_after not in FAIL_POINTS:
        raise ValueError(f"fail_after must be one of {FAIL_POINTS}")
    w = GoldWriter(spark, catalog_name, silver_schema, gold_schema)
    result = GoldRun()
    # Every table exists from the first run, even before the first month closes, so the
    # consumers and the quality checks always find them (empty is a valid state then).
    for spec in G.TASK_TABLES:
        ensure_table(spark, w.gold_name(spec.name), spec)
    result.linhas["parametros_risco"] = w.risk_parameters()

    cutoff, first = w.cutoff(), w.first_month()
    mark, last_processed = w.watermark()
    late, new_mark = w.late_months(mark)
    if cutoff is None or first is None:
        print(json.dumps({"gold": "sem dados na Silver"}))
        return result
    result.data_corte = cutoff.isoformat()
    month_ends = T.month_ends_between(first, cutoff)
    closed = [T.month_label(d) for d in month_ends]
    new, redo = plan_months(closed, last_processed, late, recompute_all)
    result.meses_novos, result.meses_reprocessados = new, redo
    months = sorted(set(new) | set(redo))
    if not months:
        w.save_watermark(new_mark, closed[-1] if closed else last_processed)
        return result

    ends = [d for d in month_ends if T.month_label(d) in months]
    dim_cliente, dim_produto = w.gold("dim_cliente"), w.gold("dim_produto")
    open_rows = T.open_installments(
        w.silver("contratos"),
        w.silver("parcelas"),
        w.silver("pagamentos"),
        T.months_frame(spark, ends),
    )
    fact = T.portfolio_fact(T.contract_month_balances(open_rows), dim_cliente, dim_produto)
    cond = months_condition(months)
    keys = G.MONTHLY_KEYS
    result.linhas["fct_carteira_mensal"] = w.merge(
        fact, G.FCT_CARTEIRA_MENSAL, keys["fct_carteira_mensal"], cond
    )
    if fail_after == "fct_carteira_mensal":
        raise RuntimeError(
            "falha forçada depois da fct_carteira_mensal (parâmetro falhar_apos), "
            "para testar o reparo da execução"
        )

    fact = w.gold("fct_carteira_mensal").where(F.col("mes_referencia").isin(months))
    products = {
        G.CARTEIRA_POR_SAFRA: T.vintage_product(fact, w.gold("dim_safra")),
        G.INADIMPLENCIA_OVER90: T.over90_product(fact, dim_cliente, dim_produto),
        G.PROVISAO_PERDA_ESPERADA: T.expected_loss_product(
            fact, dim_produto, w.gold("parametros_risco")
        ),
        G.RECONCILIACAO: T.reconciliation(
            fact,
            w.silver("scr_mercado_mensal"),
            w.silver("bureau_mensal"),
            w.silver("scr_mercado_mensal_quarentena"),
            w.silver("bureau_mensal_quarentena"),
            months,
            cutoff,
        ),
    }
    for spec, df in products.items():
        result.linhas[spec.name] = w.merge(df, spec, keys[spec.name], cond)

    w.save_watermark(new_mark, closed[-1])
    return result
