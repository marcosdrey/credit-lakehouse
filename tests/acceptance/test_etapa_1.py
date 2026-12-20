"""Stage 1 "done when": running the ingestion twice in a row duplicates no row.

Runs the deployed daily job against a disposable copy of everything (see conftest):

1. simulate 5 days that include the February month close, then ingest;
2. store the counts of every Bronze table;
3. ingest again with nothing new: counts must be equal and no primary key repeated;
4. simulate one more day and ingest: only new or changed rows come in;
5. simulate up to the March close, then fake a crash between the MERGE and the
   watermark update (rewind the watermark) and ingest again: no duplicates;
6. the new column of scr_mercado_mensal (March) shows up in Bronze.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_1.py \
        -m acceptance -s
"""

from __future__ import annotations

import json

import pytest

from generator.dirt import SCR_NEW_COLUMN
from generator.simulate import PRIMARY_KEYS, TABLE_ORDER

pytestmark = pytest.mark.acceptance

START = "2024-02-26"
CUSTOMERS = "300"
INGESTION = ["extrair_lakebase", "ingerir_arquivos"]
FILES = ("bureau_mensal", "scr_mercado_mensal")


def bronze_counts(env) -> dict[str, dict[str, int]]:
    """Rows and distinct primary keys of each Lakebase table; rows per file for files."""
    out = {}
    for table in TABLE_ORDER:
        keys = ", ".join(PRIMARY_KEYS[table])
        rows, distinct = env.sql(
            f"SELECT count(*), count(DISTINCT {keys}) FROM credit_dev.{env.name}.{table}"
        )[0]
        out[table] = {"rows": int(rows), "distinct_keys": int(distinct)}
    for table in FILES:
        for path, rows in env.sql(
            f"SELECT _arquivo_origem, count(*) FROM credit_dev.{env.name}.{table} GROUP BY 1"
        ):
            out[f"{table}:{path.rsplit('/', 1)[-1]}"] = {"rows": int(rows)}
    return out


def lakebase_counts(env) -> dict[str, int]:
    from generator import lakebase
    from tests.acceptance.conftest import DATABASE, ENDPOINT

    with lakebase.connect(ENDPOINT, DATABASE) as conn:
        return lakebase.counts(conn, env.name)


def watermarks(env) -> dict[str, str]:
    control = f"credit_dev.{env.name}._controle_extracao"
    return dict(env.sql(f"SELECT tabela, marca_dagua FROM {control}"))


def assert_no_duplicate_keys(counts: dict) -> None:
    for table in TABLE_ORDER:
        assert counts[table]["rows"] == counts[table]["distinct_keys"], (table, counts[table])


@pytest.fixture(scope="module")
def scenario(disposable):
    env = disposable
    log = {}

    # 1. five days, including the February close (files for 2024-02)
    env.run_job(days="5", start_date=START, customers=CUSTOMERS)
    log["1_after_first_ingestion"] = bronze_counts(env)

    # 2-3. ingestion again, nothing new generated
    env.run_job(only=INGESTION, start_date=START, customers=CUSTOMERS)
    log["3_after_second_ingestion"] = bronze_counts(env)

    # 4. one more simulated day
    before = watermarks(env)
    started = env.sql("SELECT current_timestamp()")[0][0]
    env.run_job(days="1", start_date=START, customers=CUSTOMERS)
    log["4_watermarks_before"] = before
    log["4_rows_entered"] = {
        t: int(
            env.sql(
                f"SELECT count(*) FROM credit_dev.{env.name}.{t} WHERE _ingestao_em > '{started}'"
            )[0][0]
        )
        for t in TABLE_ORDER
    }
    log["4_after_new_day"] = bronze_counts(env)
    log["4_lakebase"] = lakebase_counts(env)
    log["4_rows_entered_below_old_watermark"] = {
        t: int(
            env.sql(
                f"SELECT count(*) FROM credit_dev.{env.name}.{t} "
                f"WHERE _ingestao_em > '{started}' AND updated_at < '{before[t]}'"
            )[0][0]
        )
        for t in TABLE_ORDER
        if t in before
    }

    # 5. up to the March close, then a fake crash: the MERGE happened but the
    #    watermark was not moved. Rewinding it reproduces exactly that state.
    env.run_job(days="31", start_date=START, customers=CUSTOMERS)
    log["5_after_march"] = bronze_counts(env)
    log["5_lakebase"] = lakebase_counts(env)
    log["5_ingested_at"] = dict(
        env.sql(f"SELECT 'parcelas', max(_ingestao_em) FROM credit_dev.{env.name}.parcelas")
    )
    for table, mark in before.items():
        env.sql(
            f"UPDATE credit_dev.{env.name}._controle_extracao "
            f"SET marca_dagua = '{mark}' WHERE tabela = '{table}'"
        )
    env.run_job(only=INGESTION, start_date=START, customers=CUSTOMERS)
    log["5_after_crash_and_rerun"] = bronze_counts(env)
    log["5_ingested_at_after_rerun"] = dict(
        env.sql(f"SELECT 'parcelas', max(_ingestao_em) FROM credit_dev.{env.name}.parcelas")
    )

    # 6. the new SCR column
    log["6_scr_columns"] = [
        r[0] for r in env.sql(f"DESCRIBE credit_dev.{env.name}.scr_mercado_mensal")
    ]
    log["6_new_column_by_month"] = env.sql(
        f"SELECT mes_referencia, count({SCR_NEW_COLUMN}), count(*), count(_rescued_data) "
        f"FROM credit_dev.{env.name}.scr_mercado_mensal GROUP BY 1 ORDER BY 1"
    )
    print("\n" + json.dumps(log, indent=1, default=str))
    return log


def test_first_ingestion_loads_every_table(scenario):
    counts = scenario["1_after_first_ingestion"]
    assert counts["clientes"]["rows"] == int(CUSTOMERS)
    assert counts["propostas"]["rows"] > 0
    assert "bureau_mensal:bureau_mensal_2024-02.csv" in counts
    assert "scr_mercado_mensal:scr_mercado_mensal_2024-02.csv" in counts
    assert_no_duplicate_keys(counts)


def test_second_ingestion_changes_nothing(scenario):
    assert scenario["3_after_second_ingestion"] == scenario["1_after_first_ingestion"]


def test_new_day_brings_only_new_or_changed_rows(scenario):
    counts, source = scenario["4_after_new_day"], scenario["4_lakebase"]
    assert_no_duplicate_keys(counts)
    for table in TABLE_ORDER:  # Bronze holds exactly one row per source row
        assert counts[table]["rows"] == source[table], table
    assert set(scenario["4_rows_entered_below_old_watermark"].values()) == {0}
    assert counts["propostas"]["rows"] > scenario["3_after_second_ingestion"]["propostas"]["rows"]


def test_rerun_after_crash_duplicates_nothing(scenario):
    after, rerun = scenario["5_after_march"], scenario["5_after_crash_and_rerun"]
    assert_no_duplicate_keys(rerun)
    assert rerun == after
    for table in TABLE_ORDER:
        assert after[table]["rows"] == scenario["5_lakebase"][table], table
    # Re-reading the same rows rewrote none of them (the MERGE guard on updated_at).
    assert scenario["5_ingested_at_after_rerun"] == scenario["5_ingested_at"]


def test_new_scr_column_reached_bronze(scenario):
    assert SCR_NEW_COLUMN in scenario["6_scr_columns"]
    by_month = {m: (int(new), int(total), int(rescued)) for m, new, total, rescued in
                scenario["6_new_column_by_month"]}  # fmt: skip
    assert by_month["2024-02"][0] == 0  # February had no such column
    assert by_month["2024-03"][0] == by_month["2024-03"][1]  # March has it in every row
    assert all(rescued == 0 for _, _, rescued in by_month.values())


def test_lakebase_matches_the_in_memory_simulation(disposable, scenario):
    """Three separate generator runs (5 + 1 + 31 days, the state reloaded from Lakebase
    each time) produce exactly what one in-memory run of 37 days produces."""
    from datetime import date

    from generator import lakebase
    from generator.simulate import SimConfig, dataset_fingerprint, simulate_days
    from tests.acceptance.conftest import DATABASE, ENDPOINT, SEED

    config = SimConfig(seed=int(SEED), start_date=date.fromisoformat(START), n_customers=300)
    memory = dataset_fingerprint(*simulate_days(config, config.start_date, 37))
    with lakebase.connect(ENDPOINT, DATABASE) as conn:
        db = lakebase.fingerprint(conn, disposable.name)
    assert {t: db[t]["sha256"] for t in TABLE_ORDER} == {t: memory[t] for t in TABLE_ORDER}
