"""End to end: the whole daily job, from the generator to the quality tests.

Runs the sandbox copy of the job, rebuilt from the local code and emptied first
(tests/sandbox.py), with a small seed: 100 customers, 35 days crossing the January close
(the first installments are paid in early February). This is the integration test the CI
runs on every pull request, so it is kept to a single run (Free Edition quota).

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/integration/test_end_to_end.py \
        -m integration -s
"""

from __future__ import annotations

import json

import pytest

from tests.sandbox import gold_fingerprint

pytestmark = pytest.mark.integration

START, DAYS, CUSTOMERS = "2024-01-01", "35", "100"


@pytest.fixture(scope="module")
def result(sandbox_env):
    env = sandbox_env
    s = f"credit_dev.{env.silver_schema}"
    run = env.run_job(days=DAYS, start_date=START, customers=CUSTOMERS)
    log = {
        "tasks": sorted((t.task_key, t.state.result_state.value) for t in run.tasks),
        "dim_cliente": env.sql(
            f"SELECT count(*), count_if(sk_cliente = -1), count(DISTINCT sk_cliente) "
            f"FROM {s}.dim_cliente"
        )[0],
        "dims": {
            t: int(env.sql(f"SELECT count(*) FROM {s}.{t}")[0][0])
            for t in ("dim_produto", "dim_tempo", "dim_safra", "fct_pagamentos")
        },
        "meses": env.sql(f"SELECT DISTINCT mes_referencia FROM {s}.fct_carteira_mensal ORDER BY 1"),
        "reconciliacao": env.sql(
            f"SELECT status, coalesce(motivo, ''), count(*) FROM {s}.reconciliacao "
            "GROUP BY ALL ORDER BY ALL"
        ),
        "fingerprint": gold_fingerprint(env.sql, env.silver_schema),
    }
    print("\n" + json.dumps(log, indent=1, default=str))
    return log


TASKS = {
    "ddl", "simular", "extrair_lakebase", "ingerir_arquivos", "governanca", "pipeline",
    "gold_incremental", "testes_qualidade", "etiquetar_pii", "semantica", "sincronizar_app",
}  # fmt: skip


def test_every_task_succeeds_including_the_quality_tests(result):
    assert {t for t, _ in result["tasks"]} == TASKS
    assert all(state == "SUCCESS" for _, state in result["tasks"]), result["tasks"]


def test_star_schema_is_populated(result):
    rows, unknown, distinct = (int(x) for x in result["dim_cliente"])
    assert rows == int(CUSTOMERS) + 1 and unknown == 1 and distinct == rows
    assert result["dims"]["dim_produto"] == 5  # 4 products + unknown
    assert result["dims"]["fct_pagamentos"] > 0
    assert result["meses"] == [["2024-01"]]


def test_reconciliation_has_no_divergence(result):
    statuses = {status for status, _, _ in result["reconciliacao"]}
    assert "DIVERGENTE" not in statuses
    assert "FECHADO" in statuses


def test_every_gold_table_has_rows(result):
    for table, (count, _) in result["fingerprint"].items():
        assert int(count) > 0, table
