"""Auto Loader ingestion of the monthly CSV files into Bronze.

- ``cloudFiles`` with a ``schemaLocation`` (the inferred schema and its history) and a
  checkpoint (which files were already ingested): a second run reads nothing again.
- CSV columns are inferred as strings; schema hints type only the known numeric columns.
  Dates stay as text: the two formats (rule 12) are the Silver's problem.
- ``addNewColumns``: when a file brings a new column, the stream stops with
  ``UnknownFieldException`` after saving the new schema; the next start uses it.
  The restart is the task retry of the job (``max_retries``). Restarting inside the
  same task does not help: the task runner marks the command as failed as soon as
  any stream ended with an error (tested on 2026-12-20, see ADR 0005).
- Trigger ``availableNow``: process what is there and stop (serverless supports only
  this one and the deprecated ``once``).

Docs: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class FileSource:
    name: str
    schema_hints: str


FILE_SOURCES = (
    FileSource(
        "bureau_mensal",
        "cliente_id BIGINT, score INT, qtd_consultas_90d INT",
    ),
    FileSource(
        "scr_mercado_mensal",
        "cliente_id BIGINT, carteira_instituicao DECIMAL(14,2), "
        "vencido_instituicao DECIMAL(14,2), dias_atraso_max INT, "
        "carteira_outras_instituicoes DECIMAL(14,2), qtd_instituicoes INT",
    ),
)


def is_schema_change(error: Exception) -> bool:
    text = f"{type(error).__name__} {error}"
    return "UnknownFieldException" in text or "UNKNOWN_FIELD_EXCEPTION" in text


def _start(spark, source: FileSource, input_path: str, state_path: str, target: str):
    from pyspark.sql import functions as F  # noqa: N812

    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{state_path}/schema")
        .option("cloudFiles.schemaHints", source.schema_hints)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(input_path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_arquivo_origem"),
            F.current_timestamp().alias("_ingestao_em"),
        )
        .writeStream.option("checkpointLocation", f"{state_path}/checkpoint")
        .option("mergeSchema", "true")  # lets the Delta table gain the new column
        .trigger(availableNow=True)
        .toTable(target)
    )


def ingest_file(spark, source: FileSource, input_path: str, state_path: str, target: str) -> None:
    """Run the stream until there is nothing left to read."""
    try:
        _start(spark, source, input_path, state_path, target).awaitTermination()
    except Exception as error:
        if is_schema_change(error):
            print(
                f"{source.name}: new column detected; the schema location was updated and "
                "the task retry will resume with the evolved schema (expected behavior)"
            )
        raise


def has_files(path: str) -> bool:
    """Auto Loader cannot infer a schema from an empty folder, so skip until a month closes."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import NotFound

    try:
        return any(True for _ in WorkspaceClient().files.list_directory_contents(path))
    except NotFound:
        return False


def ingest_all(
    spark, landing_path: str, autoloader_path: str, catalog: str, schema: str
) -> dict[str, str]:
    from credit_lakehouse.ingestion.lakebase_extract import quote

    result = {}
    for source in FILE_SOURCES:
        input_path = f"{landing_path.rstrip('/')}/{source.name}/"
        if not has_files(input_path):
            result[source.name] = "no files yet"
            continue
        ingest_file(
            spark,
            source,
            input_path,
            f"{autoloader_path.rstrip('/')}/{source.name}",
            quote(catalog, schema, source.name),
        )
        result[source.name] = "ok"
    return result
