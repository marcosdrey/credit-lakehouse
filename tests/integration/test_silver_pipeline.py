"""Silver pipeline with known input -> expected output (SCD type 2 above all).

Builds a tiny Bronze by hand in a disposable schema, runs a disposable copy of the
deployed pipeline (tests/pipeline_copy.py) after each change and checks:

1. masked CPF standardized; invalid CPF in quarantine with its reason;
2. an income change opens a new version in dim_cliente and closes the old one;
3. a change in an untracked column (name) updates the current version in place;
4. a change that arrives late (updated_at older than the current version) lands in
   the right place of the history and does not overwrite the SCD type 1 table;
5. a run with nothing new changes nothing;
6. the orphan payment goes to quarantine and shows up in the event log metrics;
   a payment posted after the month close is flagged for reprocessing.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/integration -m integration -s
"""

from __future__ import annotations

import contextlib
import json
import os
import uuid

import pytest

from tests.pipeline_copy import CATALOG, expectation_metrics, pipeline_copy

pytestmark = pytest.mark.integration

SOURCE = "credit_core_dev.credit_core"  # only its column types are used
ENTITIES = ("clientes", "propostas", "contratos", "parcelas", "pagamentos", "eventos_cobranca")

T1, T2, T3 = "2024-01-10 08:00:00", "2024-02-10 08:00:00", "2024-03-10 08:00:00"
CPF_OK, CPF_OK_MASKED, CPF_BAD = "52998224725", "529.982.247-25", "52998224724"
CNPJ_OK = "11222333000181"


@pytest.fixture(scope="module")
def workspace():
    if not (os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST")):
        pytest.skip("needs Databricks credentials")
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


@pytest.fixture(scope="module")
def env(workspace):
    from databricks.sdk.errors import NotFound

    from tests.acceptance.conftest import run_sql

    schema = f"tmp_it_{uuid.uuid4().hex[:6]}"  # Bronze
    out = f"{schema}_silver"  # Silver and Gold
    for name in (schema, out):
        workspace.schemas.create(name=name, catalog_name=CATALOG, comment="integration test")

    def sql(statement: str):
        return run_sql(workspace, statement)

    try:
        for t in ENTITIES:  # empty Bronze copies with the real types and CDF on
            sql(
                f"CREATE TABLE {CATALOG}.{schema}.{t} "
                "TBLPROPERTIES (delta.enableChangeDataFeed = true) AS "
                f"SELECT *, current_timestamp() AS _ingestao_em, '' AS _origem "
                f"FROM {SOURCE}.{t} LIMIT 0"
            )
        with pipeline_copy(workspace, schema, out) as pipeline:
            yield schema, out, sql, pipeline
    finally:
        for name in (schema, out):
            with contextlib.suppress(NotFound):
                workspace.schemas.delete(f"{CATALOG}.{name}", force=True)


def cliente(cid, tipo, doc, renda, segmento, agencia, nome, ts) -> str:
    return (
        f"({cid}, '{tipo}', '{doc}', '{nome}', {renda}, '{segmento}', '{agencia}', "
        f"DATE'2023-06-01', TIMESTAMP'{T1}', TIMESTAMP'{ts}', current_timestamp(), 'teste')"
    )


@pytest.fixture(scope="module")
def scenario(env):
    schema, out, sql, pipeline = env
    b = f"{CATALOG}.{schema}"  # Bronze, written by the test
    s = f"{CATALOG}.{out}"  # Silver and Gold, written by the pipeline
    log = {}

    def dim():
        return sql(
            f"SELECT cliente_id, renda_mensal, nome, CAST(__START_AT AS STRING), "
            f"CAST(__END_AT AS STRING) FROM {s}.clientes_historico ORDER BY cliente_id, __START_AT"
        )

    # Run 1: three customers, a contract, a payment, an orphan payment, a late one.
    sql(
        f"INSERT INTO {b}.clientes VALUES "
        + ", ".join(
            [
                cliente(1, "PF", CPF_OK_MASKED, 3000, "Varejo", "0001", "Ana", T1),
                cliente(2, "PJ", CNPJ_OK, 90000, "Empresas", "0002", "Loja X", T1),
                cliente(3, "PF", CPF_BAD, 2000, "Varejo", "0001", "Bia", T1),
            ]
        )
    )
    sql(
        f"INSERT INTO {b}.contratos VALUES ('C1', 'P1', 1, 'credito_pessoal', DATE'2024-01-05', "
        "'2024-01', 5000, 0.04, 12, 532.76, 'ATIVO', NULL, "
        f"TIMESTAMP'{T1}', TIMESTAMP'{T1}', current_timestamp(), 'teste')"
    )
    sql(
        f"INSERT INTO {b}.pagamentos VALUES "
        f"('PG-C1-001', 'C1', 1, DATE'2024-02-05', 532.76, TIMESTAMP'2024-02-05 10:00:00', "
        f"TIMESTAMP'2024-02-05 10:00:00', current_timestamp(), 'teste'), "
        f"('PG-C1-002', 'C1', 2, DATE'2024-02-29', 532.76, TIMESTAMP'2024-03-02 10:00:00', "
        f"TIMESTAMP'2024-03-02 10:00:00', current_timestamp(), 'teste'), "
        f"('PG-ORFAO-1', 'C-NAO-EXISTE', 1, DATE'2024-02-06', 100.00, "
        f"TIMESTAMP'2024-02-06 10:00:00', TIMESTAMP'2024-02-06 10:00:00', current_timestamp(), "
        "'teste')"
    )
    pipeline.run()
    log["1_dim"] = dim()
    log["1_clientes"] = sql(
        f"SELECT cliente_id, cpf_cnpj, documento_com_mascara FROM {s}.clientes ORDER BY 1"
    )
    log["1_quarentena"] = sql(
        f"SELECT cliente_id, motivo_quarentena FROM {s}.clientes_quarentena ORDER BY 1"
    )
    log["1_pagamentos"] = sql(
        f"SELECT pagamento_id, chegou_apos_fechamento, CAST(mes_reprocessar AS STRING) "
        f"FROM {s}.pagamentos ORDER BY 1"
    )
    log["1_pagamentos_quarentena"] = sql(
        f"SELECT pagamento_id, motivo_quarentena FROM {s}.pagamentos_quarentena"
    )

    # Run 2: customer 1 changes income (tracked); customer 2 changes name (untracked).
    sql(f"UPDATE {b}.clientes SET renda_mensal = 5000, updated_at = '{T3}' WHERE cliente_id = 1")
    sql(f"UPDATE {b}.clientes SET nome = 'Loja Y', updated_at = '{T2}' WHERE cliente_id = 2")
    pipeline.run()
    log["2_dim"] = dim()

    # Run 3: a change of customer 1 that happened at T2 arrives only now (out of order).
    sql(f"UPDATE {b}.clientes SET renda_mensal = 4000, updated_at = '{T2}' WHERE cliente_id = 1")
    pipeline.run()
    log["3_dim"] = dim()
    log["3_clientes_1"] = sql(f"SELECT renda_mensal FROM {s}.clientes WHERE cliente_id = 1")

    # Run 4: nothing new.
    pipeline.run()
    log["4_dim"] = dim()
    log["metrics"] = {
        f"{d}.{n}": v for (d, n), v in expectation_metrics(sql, out).items()
    }  # fmt: skip
    print("\n" + json.dumps(log, indent=1, default=str))
    return log


def test_document_standardized_and_invalid_one_quarantined(scenario):
    assert scenario["1_clientes"] == [["1", CPF_OK, "true"], ["2", CNPJ_OK, "false"]]
    assert scenario["1_quarentena"] == [["3", "documento_valido"]]


def test_first_load_opens_one_current_version_per_valid_customer(scenario):
    assert [(r[0], r[4]) for r in scenario["1_dim"]] == [("1", None), ("2", None)]


def test_income_change_opens_a_new_version(scenario):
    rows = [r for r in scenario["2_dim"] if r[0] == "1"]
    assert [(r[1], r[3], r[4]) for r in rows] == [
        ("3000.00", T1, T3),
        ("5000.00", T3, None),
    ]


def test_untracked_change_updates_in_place(scenario):
    rows = [r for r in scenario["2_dim"] if r[0] == "2"]
    assert [(r[2], r[3], r[4]) for r in rows] == [("Loja Y", T1, None)]


def test_late_change_lands_in_the_right_place(scenario):
    rows = [r for r in scenario["3_dim"] if r[0] == "1"]
    assert [(r[1], r[3], r[4]) for r in rows] == [
        ("3000.00", T1, T2),
        ("4000.00", T2, T3),
        ("5000.00", T3, None),
    ]
    # SCD type 1 keeps the most recent by updated_at, not the last to arrive.
    assert scenario["3_clientes_1"] == [["5000.00"]]


def test_rerun_without_changes_changes_nothing(scenario):
    assert scenario["4_dim"] == scenario["3_dim"]


def test_payments_orphan_quarantined_and_late_posting_flagged(scenario):
    assert scenario["1_pagamentos"] == [
        ["PG-C1-001", "false", None],
        ["PG-C1-002", "true", "2024-02-01"],
    ]
    assert scenario["1_pagamentos_quarentena"] == [["PG-ORFAO-1", "contrato_existe"]]
    passed, failed = scenario["metrics"]["pagamentos_validados.contrato_existe"]
    assert (passed, failed) == (2, 1)
    assert scenario["metrics"]["clientes_validados.documento_valido"][1] == 1
