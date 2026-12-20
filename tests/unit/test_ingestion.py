"""Pure parts of the Bronze ingestion (no Spark needed)."""

from credit_lakehouse.ingestion.autoloader import FILE_SOURCES, is_schema_change
from credit_lakehouse.ingestion.lakebase_extract import merge_statement, quote
from credit_lakehouse.ingestion.main import build_parser
from generator.simulate import PRIMARY_KEYS, TABLE_ORDER


def test_quote_escapes_backticks():
    assert quote("credit_dev", "bronze", "clientes") == "`credit_dev`.`bronze`.`clientes`"
    assert quote("a`b") == "`a``b`"


def test_merge_joins_on_every_key_and_only_updates_newer_rows():
    stmt = merge_statement("`c`.`s`.`parcelas`", "_lote", PRIMARY_KEYS["parcelas"])
    on = "ON t.`contrato_id` = s.`contrato_id` AND t.`numero_parcela` = s.`numero_parcela`"
    assert on in stmt
    assert "WHEN MATCHED AND s.`updated_at` > t.`updated_at` THEN UPDATE SET *" in stmt
    assert "WHEN NOT MATCHED THEN INSERT *" in stmt
    assert "DELETE" not in stmt  # Bronze never loses rows


def test_every_source_table_has_a_primary_key():
    assert set(TABLE_ORDER) == set(PRIMARY_KEYS)


def test_schema_change_detection():
    assert is_schema_change(Exception("[UNKNOWN_FIELD_EXCEPTION.NEW_FIELDS_IN_FILE] ..."))
    assert is_schema_change(RuntimeError("org.apache.spark.sql...UnknownFieldException: x"))
    assert not is_schema_change(Exception("PERMISSION_DENIED"))


def test_file_sources_leave_dates_as_text():
    hints = {s.name: s.schema_hints for s in FILE_SOURCES}
    assert set(hints) == {"bureau_mensal", "scr_mercado_mensal"}
    assert "data_referencia" not in hints["bureau_mensal"]  # two formats: Silver parses


def test_cli_parses_both_commands():
    args = build_parser().parse_args(
        ["lakebase", "--source-catalog", "a", "--source-schema", "b", "--catalog", "c",
         "--schema", "d"]
    )  # fmt: skip
    assert (args.command, args.source_catalog, args.schema) == ("lakebase", "a", "d")
    args = build_parser().parse_args(
        ["files", "--landing-path", "/Volumes/x", "--autoloader-path", "/Volumes/y",
         "--catalog", "c", "--schema", "d"]
    )  # fmt: skip
    assert args.command == "files"
