"""Incremental extraction of the Lakebase credit core into Bronze (ADR 0005).

For each source table:

1. read the watermark (largest ``updated_at`` already loaded) from the control table;
2. fix the upper bound of this batch: ``max(updated_at)`` of the rows >= watermark;
3. MERGE the rows in [watermark, upper bound] into Bronze by primary key;
4. only then move the watermark to the upper bound.

If the run dies between 3 and 4, the next run reads the same interval again and
the MERGE makes the repetition harmless: nothing is duplicated. The lower bound uses
``>=`` (not ``>``) so rows that share the watermark's timestamp are never skipped.

The source is the read-only Unity Catalog catalog registered from the Lakebase
database (https://docs.databricks.com/aws/en/oltp/projects/register-uc).
"""

from __future__ import annotations

from dataclasses import dataclass

from generator.simulate import PRIMARY_KEYS, TABLE_ORDER

CONTROL_TABLE = "_controle_extracao"
WATERMARK_COLUMN = "updated_at"


@dataclass(frozen=True)
class ExtractResult:
    tabela: str
    marca_dagua_anterior: str | None
    marca_dagua_nova: str | None
    linhas_inseridas: int
    linhas_atualizadas: int


def quote(*parts: str) -> str:
    """Fully qualified, back-quoted name: quote('c', 's', 't') -> `c`.`s`.`t`."""
    return ".".join(f"`{p.replace('`', '``')}`" for p in parts)


def merge_statement(target: str, source_view: str, keys: tuple[str, ...]) -> str:
    """MERGE that inserts new keys and updates a key only when the source is newer.

    The ``s.updated_at > t.updated_at`` guard makes re-reading a row a no-op: the
    Bronze row keeps its original ``_ingestao_em``.
    """
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    return (
        f"MERGE INTO {target} AS t USING {source_view} AS s ON {on} "
        f"WHEN MATCHED AND s.`{WATERMARK_COLUMN}` > t.`{WATERMARK_COLUMN}` THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def control_table_ddl(control: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {control} ("
        "tabela STRING NOT NULL, "
        "marca_dagua STRING COMMENT 'max(updated_at) already merged, as text in UTC', "
        "linhas_inseridas BIGINT, "
        "linhas_atualizadas BIGINT, "
        "atualizado_em TIMESTAMP) "
        "COMMENT 'Watermark of the incremental extraction from Lakebase (ADR 0005)'"
    )


def watermark_merge(control: str) -> str:
    return (
        f"MERGE INTO {control} AS t USING _nova_marca AS s ON t.tabela = s.tabela "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


CDF_PROPERTY = "delta.enableChangeDataFeed"


def enable_change_data_feed(spark, target: str) -> None:
    """Turn on the Delta change data feed of a Bronze table, once (ADR 0007).

    The Silver pipeline streams the changes (inserts and MERGE updates) from it. The
    ALTER runs only when the property is missing, so it adds no empty commit per run.
    https://docs.databricks.com/aws/en/delta/delta-change-data-feed
    """
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {target}").collect()}
    if props.get(CDF_PROPERTY, "false").lower() != "true":
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ({CDF_PROPERTY} = true)")


def read_watermark(spark, control: str, table: str) -> str | None:
    rows = spark.sql(
        f"SELECT marca_dagua FROM {control} WHERE tabela = :tabela", args={"tabela": table}
    ).collect()
    return rows[0]["marca_dagua"] if rows else None


def extract_table(
    spark,
    table: str,
    source_catalog: str,
    source_schema: str,
    target_catalog: str,
    target_schema: str,
) -> ExtractResult:
    from pyspark.sql import functions as F  # noqa: N812

    source = quote(source_catalog, source_schema, table)
    target = quote(target_catalog, target_schema, table)
    control = quote(target_catalog, target_schema, CONTROL_TABLE)
    keys = PRIMARY_KEYS[table]

    df = spark.table(source)
    ts_type = df.schema[WATERMARK_COLUMN].dataType
    if not spark.catalog.tableExists(f"{target_catalog}.{target_schema}.{table}"):
        # Created up front, empty, so Bronze has every table even before its first row.
        (
            df.limit(0)
            .withColumn("_ingestao_em", F.current_timestamp())
            .withColumn("_origem", F.lit(""))
            .write.saveAsTable(target)
        )
    enable_change_data_feed(spark, target)
    previous = read_watermark(spark, control, table)
    if previous is not None:
        # Casting the text to the column's own type avoids any time zone conversion.
        df = df.where(F.col(WATERMARK_COLUMN) >= F.lit(previous).cast(ts_type))

    # Step 2: freeze the upper bound before reading the batch, so rows committed
    # meanwhile are left for the next run instead of being skipped by the watermark.
    upper = df.agg(F.max(WATERMARK_COLUMN).cast("string").alias("m")).first()["m"]
    if upper is None:
        return ExtractResult(table, previous, previous, 0, 0)

    batch = (
        df.where(F.col(WATERMARK_COLUMN) <= F.lit(upper).cast(ts_type))
        .withColumn("_ingestao_em", F.current_timestamp())
        .withColumn("_origem", F.lit(f"lakebase:{source_catalog}.{source_schema}.{table}"))
    )

    batch.createOrReplaceTempView("_lote")
    metrics = spark.sql(merge_statement(target, "_lote", keys)).first()
    inserted = int(metrics["num_inserted_rows"])
    updated = int(metrics["num_updated_rows"])

    # Step 4: the watermark moves only after the MERGE succeeded.
    spark.sql(
        "SELECT :tabela AS tabela, :marca AS marca_dagua, "
        "CAST(:ins AS BIGINT) AS linhas_inseridas, CAST(:upd AS BIGINT) AS linhas_atualizadas, "
        "current_timestamp() AS atualizado_em",
        args={"tabela": table, "marca": upper, "ins": inserted, "upd": updated},
    ).createOrReplaceTempView("_nova_marca")
    spark.sql(watermark_merge(control))
    return ExtractResult(table, previous, upper, inserted, updated)


def extract_all(
    spark,
    source_catalog: str,
    source_schema: str,
    target_catalog: str,
    target_schema: str,
    tables: tuple[str, ...] = TABLE_ORDER,
) -> list[ExtractResult]:
    # Timestamps in the core have no time zone; a fixed session zone keeps the
    # text form of the watermark stable between runs.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(control_table_ddl(quote(target_catalog, target_schema, CONTROL_TABLE)))
    return [
        extract_table(spark, t, source_catalog, source_schema, target_catalog, target_schema)
        for t in tables
    ]
