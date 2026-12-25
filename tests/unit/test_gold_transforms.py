"""Gold transforms on real Spark (Databricks Connect serverless), with hand-made inputs.

Skipped without Databricks credentials, like test_silver_transforms.py. Each scenario
is small enough to check by hand; the comments show the arithmetic.
"""

from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal

import pytest

from credit_lakehouse.gold import catalog as C  # noqa: N812
from credit_lakehouse.gold import transforms as T  # noqa: N812
from generator import rules

pytestmark = pytest.mark.spark

D = Decimal
JAN, FEB, MAR = date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 31)


@pytest.fixture(scope="module")
def spark():
    if not (os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST")):
        pytest.skip("needs Databricks credentials for Databricks Connect")
    from databricks.connect import DatabricksSession

    return DatabricksSession.builder.serverless(True).getOrCreate()


CONTRATOS = "contrato_id STRING, cliente_id INT, produto STRING, safra STRING, data_origem DATE, contrato_origem_id STRING"  # noqa: E501
PARCELAS = (
    "contrato_id STRING, numero_parcela INT, data_vencimento DATE, valor_amortizacao DECIMAL(14,2)"  # noqa: E501
)
PAGAMENTOS = "contrato_id STRING, numero_parcela INT, data_pagamento DATE"
DIM_CLIENTE = (
    "sk_cliente BIGINT, cliente_id INT, segmento STRING, valido_de TIMESTAMP, valido_ate TIMESTAMP"  # noqa: E501
)


@pytest.fixture(scope="module")
def frames(spark):
    contratos = spark.createDataFrame(
        [
            ("C1", 1, "CREDITO_PESSOAL", "2024-01", date(2024, 1, 10), None),
            ("C2", 2, "CONSIGNADO", "2024-01", date(2024, 1, 15), None),
            # C3 renegotiates C2 on 2024-03-05 (rule 8)
            ("C3", 2, "CONSIGNADO", "2024-03", date(2024, 3, 5), "C2"),
        ],
        CONTRATOS,
    )
    parcelas = spark.createDataFrame(
        [
            ("C1", 1, date(2024, 2, 10), D("100.00")),
            ("C1", 2, date(2024, 3, 10), D("200.00")),
            ("C1", 3, date(2024, 4, 10), D("300.00")),
            ("C2", 1, date(2024, 2, 15), D("50.00")),
            ("C2", 2, date(2024, 3, 15), D("50.00")),
            ("C3", 1, date(2024, 4, 5), D("100.00")),
        ],
        PARCELAS,
    )
    # paid on Feb 29: the payment date decides, whenever it reached the core
    pagamentos = spark.createDataFrame([("C1", 1, date(2024, 2, 29))], PAGAMENTOS)
    dim_cliente = spark.createDataFrame(
        [
            (11, 1, "Varejo", datetime(2023, 12, 31, 8), datetime(2024, 3, 15, 9)),
            (12, 1, "Prime", datetime(2024, 3, 15, 9), None),
            (21, 2, "Varejo", datetime(2023, 12, 31, 8), None),
            (C.UNKNOWN_KEY, None, "DESCONHECIDO", None, None),
        ],
        DIM_CLIENTE,
    )
    dim_produto = spark.createDataFrame(
        [(p.sk_produto, p.produto) for p in C.PRODUCTS], "sk_produto INT, produto STRING"
    )
    return contratos, parcelas, pagamentos, dim_cliente, dim_produto


def _fact(spark, frames, pagamentos=None):
    contratos, parcelas, paid, dim_cliente, dim_produto = frames
    months = T.months_frame(spark, [JAN, FEB, MAR])
    rows = T.open_installments(contratos, parcelas, pagamentos or paid, months)
    fact = T.portfolio_fact(T.contract_month_balances(rows), dim_cliente, dim_produto)
    return {
        (r["contrato_id"], r["mes_referencia"]): r.asDict()
        for r in fact.collect()  # tiny test frame
    }


def test_balance_overdue_and_days_late_per_contract_and_month(spark, frames):
    f = _fact(spark, frames)
    assert set(f) == {
        ("C1", "2024-01"), ("C1", "2024-02"), ("C1", "2024-03"),
        ("C2", "2024-01"), ("C2", "2024-02"),  # renegotiated in March: no balance left
        ("C3", "2024-03"),  # born in March
    }  # fmt: skip
    # C1 in January: nothing due yet
    assert (f["C1", "2024-01"]["saldo_devedor"], f["C1", "2024-01"]["dias_atraso"]) == (D(600), 0)
    # C1 in February: installment 1 paid on Feb 29 (<= month end), installment 2 not due
    assert (f["C1", "2024-02"]["saldo_devedor"], f["C1", "2024-02"]["saldo_vencido"]) == (
        D(500),
        D(0),
    )
    # C1 in March: installment 2 due on Mar 10 and open -> 21 days late, band 1-30
    m = f["C1", "2024-03"]
    assert (m["saldo_devedor"], m["saldo_vencido"], m["dias_atraso"]) == (D(500), D(200), 21)
    assert (m["faixa_atraso"], m["estagio_risco"], m["qtd_parcelas_atraso"]) == ("1-30", 1, 1)
    assert m["meses_desde_origem"] == 2
    # C2 in February: installment 1 due Feb 15, open -> 14 days late
    assert (f["C2", "2024-02"]["saldo_vencido"], f["C2", "2024-02"]["dias_atraso"]) == (D(50), 14)
    assert f["C3", "2024-03"]["saldo_devedor"] == D(100)


def test_a_payment_not_yet_in_the_core_keeps_the_installment_open(spark, frames):
    no_payment = spark.createDataFrame([], PAGAMENTOS)
    f = _fact(spark, frames, pagamentos=no_payment)
    feb = f["C1", "2024-02"]
    # Feb 29 - Feb 10 = 19 days late, until the late payment arrives and February is redone
    assert (feb["saldo_devedor"], feb["saldo_vencido"], feb["dias_atraso"]) == (D(600), D(100), 19)


def test_fact_links_the_customer_version_valid_at_the_month_end(spark, frames):
    f = _fact(spark, frames)
    assert f["C1", "2024-02"]["sk_cliente"] == 11  # version until Mar 15
    assert f["C1", "2024-03"]["sk_cliente"] == 12  # new version from Mar 15
    assert f["C2", "2024-02"]["sk_cliente"] == 21
    # the segment of that version travels with the snapshot
    assert f["C1", "2024-02"]["segmento"] == "Varejo"
    assert f["C1", "2024-03"]["segmento"] == "Prime"
    assert f["C1", "2024-01"]["sk_produto"] == 1
    assert (f["C1", "2024-01"]["sk_safra"], f["C1", "2024-01"]["sk_tempo"]) == (202401, 20240131)


def test_band_and_stage_sql_match_the_generator(spark):
    from pyspark.sql import functions as F  # noqa: N812

    df = spark.range(0, 200).select(F.col("id").cast("int").alias("d"))
    rows = df.select(
        "d",
        F.expr(C.delinquency_band_sql("d")).alias("band"),
        F.expr(C.risk_stage_sql("d")).alias("stage"),
    ).collect()
    for r in rows:
        assert r["band"] == rules.delinquency_band(r["d"]), r
        assert r["stage"] == rules.risk_stage(r["d"]), r


def test_products_aggregate_the_fact(spark, frames):
    contratos, parcelas, pagamentos, dim_cliente, dim_produto = frames
    months = T.months_frame(spark, [JAN, FEB, MAR])
    fact = T.portfolio_fact(
        T.contract_month_balances(T.open_installments(contratos, parcelas, pagamentos, months)),
        dim_cliente,
        dim_produto,
    )
    dim_safra = T.vintages(contratos)
    vintage = {
        (r["safra"], r["mes_referencia"]): r for r in T.vintage_product(fact, dim_safra).collect()
    }
    # 2024-01 vintage in February: C1 500 + C2 100
    assert vintage["2024-01", "2024-02"]["saldo_devedor"] == D(600)
    assert vintage["2024-01", "2024-02"]["qtd_contratos"] == 2
    over90 = T.over90_product(fact, dim_produto).collect()
    assert {r["segmento"] for r in over90} == {"Varejo", "Prime"}
    assert all(r["pct_over90"] == 0 for r in over90)
    params = spark.createDataFrame(
        [(p.faixa_atraso, p.pd, p.lgd) for p in C.risk_parameters()],
        "faixa_atraso STRING, pd DECIMAL(6,4), lgd DECIMAL(6,4)",
    )
    loss = {
        (r["mes_referencia"], r["produto"], r["faixa_atraso"]): r
        for r in T.expected_loss_product(fact, dim_produto, params).collect()
    }
    # C1 in March: EAD 500, band 1-30 -> PD 0.08, LGD 0.45 -> 18.00
    row = loss["2024-03", "CREDITO_PESSOAL", "1-30"]
    assert (row["ead"], row["perda_esperada"]) == (D(500), D("18.00"))


SCR = "cliente_id BIGINT, mes_referencia STRING, carteira_instituicao DECIMAL(14,2), vencido_instituicao DECIMAL(14,2), dias_atraso_max INT"  # noqa: E501
BUREAU = "cliente_id BIGINT, mes_referencia STRING, possui_restricao BOOLEAN"
QUARANTINE = "cliente_id BIGINT, mes_referencia STRING"
FACT = "cliente_id INT, mes_referencia STRING, saldo_devedor DECIMAL(18,2), saldo_vencido DECIMAL(18,2), dias_atraso INT"  # noqa: E501


def _reconcile(spark, cutoff: date) -> dict[int, tuple]:
    m = "2024-02"
    fact = spark.createDataFrame(
        [
            (1, m, D(500), D(0), 0),  # matches the SCR
            (2, m, D(100), D(50), 14),  # SCR already counts a payment the core has not seen
            (5, m, D(10), D(0), 0),  # Gold below the SCR: no known rule explains it
            (6, m, D(70), D(0), 0),  # customer missing from the SCR
            (7, m, D(80), D(80), 120),  # 120 days late and the bureau shows a restriction
        ],
        FACT,
    )
    scr = spark.createDataFrame(
        [
            (1, m, D(500), D(0), 0),
            (2, m, D(50), D(0), 0),
            (3, m, D(0), D(0), 0),  # no contract on either side
            (4, m, D(0), D(0), 0),
            (5, m, D(20), D(0), 0),
            (7, m, D(80), D(80), 120),
        ],
        SCR,
    )
    bureau = spark.createDataFrame(
        [(1, m, False), (2, m, False), (3, m, False), (5, m, False), (6, m, False), (7, m, True)],
        BUREAU,
    )
    bureau_q = spark.createDataFrame([(4, m)], QUARANTINE)  # bureau row with a broken date
    scr_q = spark.createDataFrame([], QUARANTINE)
    df = T.reconciliation(fact, scr, bureau, scr_q, bureau_q, [m], cutoff)
    return {r["cliente_id"]: (r["status"], r["motivo"]) for r in df.collect()}


def test_reconciliation_statuses_right_after_the_close(spark):
    r = _reconcile(spark, date(2024, 3, 3))  # 3 days after February closed
    assert r == {
        1: ("FECHADO", None),
        2: ("EXPLICADO", "PAGAMENTO_APOS_FECHAMENTO_PENDENTE"),
        3: ("FECHADO", None),
        4: ("EXPLICADO", "BUREAU_EM_QUARENTENA"),
        5: ("DIVERGENTE", None),
        6: ("DIVERGENTE", None),
        7: ("FECHADO", None),
    }


def test_a_late_posting_older_than_the_window_is_a_divergence(spark):
    r = _reconcile(spark, date(2024, 3, 20))  # every late payment should have arrived
    assert r[2] == ("DIVERGENTE", None)


HISTORICO = "cliente_id INT, tipo_pessoa STRING, cpf_cnpj STRING, nome STRING, renda_mensal DECIMAL(14,2), segmento STRING, agencia STRING, data_cadastro DATE, __START_AT TIMESTAMP, __END_AT TIMESTAMP"  # noqa: E501


def test_first_version_is_valid_from_the_registration_date(spark):
    """A customer first seen after a change still has a version in the months before."""
    t1, t2 = datetime(2024, 2, 18, 13), datetime(2024, 3, 10, 9)
    historico = spark.createDataFrame(
        [
            (154, "PF", "1", "A", D(10320), "Prime", "0001", date(2022, 5, 1), t1, t2),
            (154, "PF", "1", "A", D(12000), "Prime", "0002", date(2022, 5, 1), t2, None),
        ],
        HISTORICO,
    )
    from pyspark.sql import functions as F  # noqa: N812

    # compare as text formatted by Spark: Connect returns timestamps in the local timezone
    versions = T.customer_versions(historico).withColumn(
        "de", F.date_format("valido_de", "yyyy-MM-dd HH:mm")
    )
    rows = {r["valido_ate"] is None: r for r in versions.collect()}
    first, current = rows[False], rows[True]
    assert first["de"] == "2022-05-01 00:00"  # stretched back to the registration
    original = historico.where("__END_AT IS NULL").select(
        F.date_format("__START_AT", "yyyy-MM-dd HH:mm")
    )
    assert current["de"] == original.first()[0]  # later versions untouched
    # the surrogate key still hashes the original start, so it is stable
    keys = T.customer_versions(historico).select("sk_cliente").collect()
    expected = historico.select(T.customer_version_key("cliente_id", "__START_AT")).collect()
    assert sorted(k[0] for k in keys) == sorted(e[0] for e in expected)
    # a January contract now finds the first version
    fact = spark.createDataFrame([(154, JAN)], "cliente_id INT, data_referencia DATE")
    linked = T.with_customer_version(fact, T.customer_versions(historico), "data_referencia")
    assert linked.first()["sk_cliente"] == first["sk_cliente"]


def test_customer_summary_keeps_every_customer_and_masks_the_document(spark):
    dim = spark.createDataFrame(
        [
            (10, 1, "Ana", "PF", "12345678901", "Varejo", "0001", False),
            (11, 1, "Ana", "PF", "12345678901", "Prime", "0002", True),
            (12, 2, "Empresa", "PJ", "12345678000199", "Empresas", "0003", True),
            (13, 3, "Leo", "PF", "*********77", "Varejo", "0001", True),  # masked by UC
            (-1, None, None, None, None, None, None, True),
        ],
        "sk_cliente BIGINT, cliente_id INT, nome STRING, tipo_pessoa STRING, cpf_cnpj STRING, "
        "segmento STRING, agencia STRING, versao_atual BOOLEAN",
    )
    fact = spark.createDataFrame(
        [
            (1, "2024-02", D("100.00"), D("100.00"), 95, "90+", 3),
            (1, "2024-02", D("50.01"), D("0.00"), 0, "EM_DIA", 1),
            (1, "2024-01", D("999.00"), D("0.00"), 0, "EM_DIA", 1),  # older month: ignored
            (9, "2024-02", D("10.00"), D("0.00"), 0, "EM_DIA", 1),  # not in the dimension
        ],
        "cliente_id INT, mes_referencia STRING, saldo_devedor DECIMAL(18,2), "
        "saldo_vencido DECIMAL(18,2), dias_atraso INT, faixa_atraso STRING, estagio_risco INT",
    )
    params = spark.createDataFrame(
        [("90+", D("1.0000"), D("0.6000")), ("EM_DIA", D("0.0200"), D("0.4500"))],
        "faixa_atraso STRING, pd DECIMAL(6,4), lgd DECIMAL(6,4)",
    )
    rows = {r["cliente_id"]: r for r in T.customer_summary(dim, fact, params, "2024-02").collect()}
    assert set(rows) == {1, 2, 3, 9}
    ana = rows[1]
    assert (ana["segmento"], ana["agencia"]) == ("Prime", "0002")
    assert (ana["qtd_contratos"], ana["qtd_contratos_over90"]) == (2, 1)
    assert (ana["saldo_devedor"], ana["saldo_over90"]) == (D("150.01"), D("100.00"))
    # 100 * 1 * 0.6 + 50.01 * 0.02 * 0.45 = 60.45009, not rounded
    assert ana["perda_esperada"] == D("60.45009")
    assert (ana["dias_atraso"], ana["estagio_risco"]) == (95, 3)
    assert rows[2]["saldo_devedor"] == 0 and rows[2]["estagio_risco"] is None
    assert rows[9]["saldo_devedor"] == D("10.00") and rows[9]["nome"] is None
    assert [rows[i]["cpf_cnpj_mascarado"] for i in (1, 2, 3)] == [
        "*********01",
        "************99",
        "*********77",
    ]
    before_first_close = T.customer_summary(dim, fact, params, None).collect()
    assert len(before_first_close) == 3
    assert all(r["mes_referencia"] is None for r in before_first_close)
