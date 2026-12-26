"""The gold_incremental task: rewrite only the affected months of the monthly Gold tables.

One run:

1. ``parametros_risco`` <- the versioned CSV (MERGE by band);
2. cutoff = the last simulated day the Silver knows (largest ``updated_at``);
3. affected months = closed months not processed yet + the ``mes_reprocessar`` of every
   payment that reached Silver after the watermark (a payment posted after the close);
4. for those months only: ``fct_carteira_mensal``, the three products and the
   reconciliation, each with one MERGE that updates changed rows, inserts new ones and
   deletes rows of those months that no longer exist (``WHEN NOT MATCHED BY SOURCE``);
5. ``cliente_resumo``: the position of every customer at the last closed month;
6. only then move the watermark.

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


def create_table_sql(name: str, spec: TableSpec) -> str:
    """CREATE TABLE IF NOT EXISTS with the clustering keys and the retention properties."""
    comment = spec.comment.replace("'", "\\'")
    keys = G.CLUSTER_BY.get(spec.name)
    cluster = f" CLUSTER BY ({', '.join(f'`{k}`' for k in keys)})" if keys else ""
    props = ", ".join(f"'{k}' = '{v}'" for k, v in G.RETENTION.items())
    return (
        f"CREATE TABLE IF NOT EXISTS {name} ({spec.ddl()}){cluster} "
        f"COMMENT '{comment}' TBLPROPERTIES ({props})"
    )


def layout_changes(
    spec: TableSpec,
    clustering: list[str],
    properties: dict[str, str],
    columns: list[str] | None = None,
) -> list:
    """What an existing table lacks: (kind, value) pairs; pure, unit tested.

    ``columns`` are the table's current columns: any column of the spec missing there
    comes back as ``add_columns`` with the column it goes after.
    """
    changes = []
    if columns is not None:
        names = spec.column_names
        missing_columns = [
            (c, names[i - 1] if i else None)
            for i, c in enumerate(spec.columns)
            if c.name not in columns
        ]
        if missing_columns:
            changes.append(("add_columns", missing_columns))
    keys = list(G.CLUSTER_BY.get(spec.name, ()))
    if keys != list(clustering or []):
        changes.append(("cluster_by", keys))
    missing = {k: v for k, v in G.RETENTION.items() if properties.get(k) != v}
    if missing:
        changes.append(("properties", missing))
    return changes


def ensure_table(spark, name: str, spec: TableSpec, layout: bool = False) -> bool:
    """Create the table, or bring an existing one to the layout of the code.

    ``CREATE TABLE IF NOT EXISTS`` does nothing to a table that exists, so a table
    created before stage 4 gets its clustering keys with ALTER TABLE ... CLUSTER BY,
    and ``OPTIMIZE ... FULL`` reclusters the data already there (once, when the keys
    change; afterwards predictive optimization keeps it clustered). The layout check
    runs once per job run (``layout=True`` at the start of ``run``), not per MERGE.

    A column the code has and the table lacks is added in place (``ADD COLUMNS ...
    AFTER``); the function then returns True, and ``run`` recomputes every month so
    the new column is filled for the history too.
    Docs: https://docs.databricks.com/aws/en/tables/clustering
          https://docs.databricks.com/aws/en/delta/update-schema
    """
    spark.sql(create_table_sql(name, spec))
    if not layout:
        return False
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {name}").collect()}
    columns = spark.table(name).columns
    evolved = False
    for kind, value in layout_changes(spec, detail["clusteringColumns"], properties, columns):
        if kind == "add_columns":
            for col, after in value:
                comment = col.comment.replace("'", "\\'")
                position = f" AFTER `{after}`" if after else " FIRST"
                spark.sql(
                    f"ALTER TABLE {name} ADD COLUMNS "
                    f"(`{col.name}` {col.type} COMMENT '{comment}'{position})"
                )
            evolved = True
        elif kind == "cluster_by":
            keys = f"({', '.join(f'`{k}`' for k in value)})" if value else "NONE"
            spark.sql(f"ALTER TABLE {name} CLUSTER BY {keys}")
            if value:
                spark.sql(f"OPTIMIZE {name} FULL")
        else:
            props = ", ".join(f"'{k}' = '{v}'" for k, v in value.items())
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ({props})")
    return evolved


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

    def customer_summary(self, month: str | None) -> int:
        """Rebuilt on every run: segment and branch change without any month closing."""
        df = T.customer_summary(
            self.gold("dim_cliente"),
            self.gold("fct_carteira_mensal"),
            self.gold("parametros_risco"),
            month,
        )
        return self.merge(df, G.CLIENTE_RESUMO, ("cliente_id",), "true")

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
    evolved = [
        ensure_table(spark, w.gold_name(spec.name), spec, layout=True) for spec in G.TASK_TABLES
    ]
    if any(evolved):
        # a column was added to an existing table: fill it for every closed month
        recompute_all = True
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
        result.linhas["cliente_resumo"] = w.customer_summary(closed[-1] if closed else None)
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
        G.INADIMPLENCIA_OVER90: T.over90_product(fact, dim_produto),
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

    result.linhas["cliente_resumo"] = w.customer_summary(closed[-1])

    w.save_watermark(new_mark, closed[-1])
    return result
