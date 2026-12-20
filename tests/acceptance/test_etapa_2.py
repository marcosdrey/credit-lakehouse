"""Stage 2 "done when": an income change in Lakebase becomes a new version in dim_cliente.

Runs against a disposable copy of everything (see conftest): the deployed job fills a
temporary Lakebase schema and a temporary Bronze, and a disposable copy of the deployed
Silver pipeline (tests/pipeline_copy.py) writes Silver and dim_cliente next to them.

1. simulate 45 days with two month closes, ingest, run the pipeline; store the
   current version of one customer in dim_cliente;
2. change that customer's income directly in Lakebase (updated_at moves too);
3. ingest + pipeline;
4. the old version is closed (__END_AT filled) and a new current one has the new income;
5. ingest + pipeline again with no change: no new version anywhere;
6. the quarantines hold exactly the dirty rows the generator injected for the seed,
   and the event log metrics count the same rows.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_2.py \
        -m acceptance -s
"""

from __future__ import annotations

import contextlib
import csv
import io
import json
from datetime import date, datetime

import pytest

from tests.pipeline_copy import expectation_metrics, pipeline_copy

pytestmark = pytest.mark.acceptance

# Long enough for every kind of dirt: two month closes (January and February), the
# first installments paid, orphan payments, late postings and a broken bureau date.
START = "2024-01-20"
DAYS = 45
CUSTOMERS = "300"
INGESTION = ["extrair_lakebase", "ingerir_arquivos"]
INCOME_STEP = 1000


def _parses(text: str) -> bool:
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            datetime.strptime(text, fmt)
            return True
        except ValueError:
            pass
    return False


def expected_dirt() -> dict[str, int]:
    """What the generator injected for this seed, from an in-memory run of the same days."""
    from generator.simulate import SimConfig, simulate_days
    from tests.acceptance.conftest import SEED

    config = SimConfig(
        seed=int(SEED), start_date=date.fromisoformat(START), n_customers=int(CUSTOMERS)
    )
    _, batches = simulate_days(config, config.start_date, DAYS)
    payments = {p.pagamento_id: p for b in batches for p in b.pagamentos}
    orphans = [p for p in payments.values() if p.pagamento_id.startswith("PG-ORFAO")]
    late = [
        p
        for p in payments.values()
        if not p.pagamento_id.startswith("PG-ORFAO")
        and (p.created_at.year, p.created_at.month)
        > (p.data_pagamento.year, p.data_pagamento.month)
    ]
    bureau, scr = {}, {}
    raw = {"bureau": 0, "scr": 0}
    for b in batches:
        for path, content in b.arquivos.items():
            month = path.rsplit("_", 1)[-1].removesuffix(".csv")
            kind = "bureau" if path.startswith("bureau") else "scr"
            target = bureau if kind == "bureau" else scr
            for row in csv.DictReader(io.StringIO(content)):
                raw[kind] += 1
                target.setdefault((row["cliente_id"], month), row)  # dedupe by natural key
    broken = [r for r in bureau.values() if not _parses(r["data_referencia"])]
    return {
        "pagamentos": len(payments) - len(orphans),
        "pagamentos_quarentena": len(orphans),
        "pagamentos_atrasados": len(late),
        "bureau_mensal": len(bureau) - len(broken),
        "bureau_mensal_quarentena": len(broken),
        "scr_mercado_mensal": len(scr),
        "scr_mercado_mensal_quarentena": 0,
        "clientes_quarentena": 0,  # the generator only creates valid CPF/CNPJ
        "bureau_duplicatas_removidas": raw["bureau"] - len(bureau),
        "scr_duplicatas_removidas": raw["scr"] - len(scr),
    }


def change_income(schema: str, cliente_id: int, step: int) -> None:
    from psycopg import sql

    from generator import lakebase
    from tests.acceptance.conftest import DATABASE, ENDPOINT

    with lakebase.connect(ENDPOINT, DATABASE) as conn:
        conn.execute(
            sql.SQL(
                "UPDATE {}.clientes SET renda_mensal = renda_mensal + %s, "
                "updated_at = localtimestamp WHERE cliente_id = %s"
            ).format(sql.Identifier(schema)),
            (step, cliente_id),
        )
        conn.commit()


@pytest.fixture(scope="module")
def silver_schema(disposable):
    """Silver and Gold of the pipeline copy: a second disposable schema (Bronze is the first)."""
    from databricks.sdk.errors import NotFound

    name = f"{disposable.name}_silver"
    disposable.workspace.schemas.create(name=name, catalog_name="credit_dev", comment="test")
    try:
        yield name
    finally:
        with contextlib.suppress(NotFound):
            disposable.workspace.schemas.delete(f"credit_dev.{name}", force=True)


@pytest.fixture(scope="module")
def scenario(disposable, silver_schema):
    env = disposable
    t = f"credit_dev.{silver_schema}"
    log = {}

    def versions(cid: int):
        return env.sql(
            f"SELECT renda_mensal, CAST(__START_AT AS STRING), CAST(__END_AT AS STRING) "
            f"FROM {t}.clientes_historico WHERE cliente_id = {cid} ORDER BY __START_AT"
        )

    def dim_summary():
        return env.sql(
            f"SELECT count(*), count_if(__END_AT IS NULL), count(DISTINCT cliente_id) "
            f"FROM {t}.clientes_historico"
        )[0]

    with pipeline_copy(env.workspace, env.name, silver_schema) as pipeline:
        # 1. a few days with the February close, then Silver
        env.run_job(days=str(DAYS), start_date=START, customers=CUSTOMERS)
        pipeline.run()
        cid = int(env.sql(f"SELECT min(cliente_id) FROM {t}.clientes_historico")[0][0])
        log["cliente_id"] = cid
        log["1_versions"] = versions(cid)
        log["1_dim"] = dim_summary()

        # 2-3. income change straight in Lakebase, then ingestion + Silver
        change_income(env.name, cid, INCOME_STEP)
        env.run_job(only=INGESTION, start_date=START, customers=CUSTOMERS)
        pipeline.run()
        log["3_versions"] = versions(cid)
        log["3_dim"] = dim_summary()

        # 5. once more with nothing new
        env.run_job(only=INGESTION, start_date=START, customers=CUSTOMERS)
        pipeline.run()
        log["5_versions"] = versions(cid)
        log["5_dim"] = dim_summary()

    # 6. dirt
    tables = [
        "pagamentos",
        "pagamentos_quarentena",
        "bureau_mensal",
        "bureau_mensal_quarentena",
        "scr_mercado_mensal",
        "scr_mercado_mensal_quarentena",
        "clientes_quarentena",
    ]
    log["6_counts"] = {x: int(env.sql(f"SELECT count(*) FROM {t}.{x}")[0][0]) for x in tables}
    for kind, table in (("bureau", "bureau_mensal"), ("scr", "scr_mercado_mensal")):
        bronze_rows = int(env.sql(f"SELECT count(*) FROM credit_dev.{env.name}.{table}")[0][0])
        kept = log["6_counts"][table] + log["6_counts"][f"{table}_quarentena"]
        log["6_counts"][f"{kind}_duplicatas_removidas"] = bronze_rows - kept
    log["6_counts"]["pagamentos_atrasados"] = int(
        env.sql(f"SELECT count_if(chegou_apos_fechamento) FROM {t}.pagamentos")[0][0]
    )
    log["6_reasons"] = env.sql(
        f"SELECT 'pagamentos', motivo_quarentena, count(*) FROM {t}.pagamentos_quarentena "
        f"GROUP BY 2 UNION ALL SELECT 'bureau', motivo_quarentena, count(*) "
        f"FROM {t}.bureau_mensal_quarentena GROUP BY 2"
    )
    log["6_expected"] = expected_dirt()
    log["6_metrics"] = {
        f"{d}.{n}": v for (d, n), v in expectation_metrics(env.sql, silver_schema).items()
    }  # fmt: skip
    print("\n" + json.dumps(log, indent=1, default=str))
    return log


def test_first_run_has_one_current_version_per_customer(scenario):
    rows, current, distinct = (int(x) for x in scenario["1_dim"])
    assert rows == current == distinct == int(CUSTOMERS)
    assert len(scenario["1_versions"]) == 1
    assert scenario["1_versions"][0][2] is None


def test_income_change_opens_a_new_version_and_closes_the_old(scenario):
    (old_income, old_start, _), = scenario["1_versions"]  # fmt: skip
    old, new = scenario["3_versions"]
    assert old[0] == old_income and old[1] == old_start
    assert old[2] is not None and old[2] == new[1]  # closed exactly where the new one starts
    assert float(new[0]) == pytest.approx(float(old_income) + INCOME_STEP)
    assert new[2] is None
    rows, current, _ = (int(x) for x in scenario["3_dim"])
    assert (rows, current) == (int(CUSTOMERS) + 1, int(CUSTOMERS))


def test_rerun_without_changes_opens_no_version(scenario):
    assert scenario["5_versions"] == scenario["3_versions"]
    assert scenario["5_dim"] == scenario["3_dim"]


def test_quarantines_hold_exactly_the_injected_dirt(scenario):
    expected = scenario["6_expected"]
    # the scenario must exercise every kind of dirt, or the test proves nothing
    for kind in (
        "pagamentos_quarentena",
        "pagamentos_atrasados",
        "bureau_mensal_quarentena",
        "bureau_duplicatas_removidas",
        "scr_duplicatas_removidas",
    ):
        assert expected[kind] > 0, kind
    assert scenario["6_counts"] == expected


def test_event_log_counts_the_quarantined_payments(scenario):
    metrics = scenario["6_metrics"]
    _, failed = metrics["pagamentos_validados.contrato_existe"]
    assert failed == scenario["6_expected"]["pagamentos_quarentena"]
    assert metrics["clientes_validados.documento_valido"][1] == 0
