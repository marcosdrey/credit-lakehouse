"""Gold pieces that need no Spark: catalog, months, MERGE text, contracts and schemas."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from credit_lakehouse.gold import catalog as C  # noqa: N812
from credit_lakehouse.gold import schemas as G  # noqa: N812
from credit_lakehouse.gold import transforms as T  # noqa: N812
from credit_lakehouse.gold.incremental import merge_statement, months_condition, plan_months
from credit_lakehouse.quality.contracts import checks_for, load_contracts, parse_contract
from generator import rules

# --- reference data stays in sync with the generator -----------------------------------


def test_product_catalog_matches_the_generator():
    assert {p.produto: p.tipo_pessoa for p in C.PRODUCTS} == {
        code: p.person_type for code, p in rules.PRODUCTS.items()
    }
    assert {p.nome_produto for p in C.PRODUCTS} == {p.name for p in rules.PRODUCTS.values()}
    keys = [p.sk_produto for p in C.PRODUCTS]
    assert len(set(keys)) == len(keys) and C.UNKNOWN_KEY not in keys


def test_delinquency_bands_match_the_generator():
    assert C.DELINQUENCY_BANDS == rules.DELINQUENCY_BANDS


def test_risk_parameters_cover_every_band_with_its_stage():
    params = C.risk_parameters()
    assert [p.faixa_atraso for p in params] == list(C.DELINQUENCY_BANDS)
    lower_bound = {"EM_DIA": 0, "1-30": 1, "31-60": 31, "61-90": 61, "90+": 91}
    for p in params:
        assert p.estagio_risco == rules.risk_stage(lower_bound[p.faixa_atraso])
        assert Decimal(0) <= p.pd <= Decimal(1) and Decimal(0) <= p.lgd <= Decimal(1)
    # PD never drops as the delay grows
    pds = [p.pd for p in params]
    assert pds == sorted(pds)


# --- months --------------------------------------------------------------------------------


def test_month_ends_include_only_closed_months():
    assert T.month_ends_between(date(2024, 1, 20), date(2024, 3, 4)) == [
        date(2024, 1, 31),
        date(2024, 2, 29),
    ]
    assert T.month_ends_between(date(2024, 1, 20), date(2024, 1, 30)) == []
    assert T.month_ends_between(date(2024, 11, 5), date(2025, 1, 31))[-1] == date(2025, 1, 31)


def test_plan_months_first_run_takes_every_closed_month():
    assert plan_months(["2024-01", "2024-02"], None, [], False) == (["2024-01", "2024-02"], [])


def test_plan_months_redoes_only_months_with_late_payments():
    closed = ["2024-01", "2024-02", "2024-03"]
    new, redo = plan_months(closed, "2024-02", ["2024-01", "2024-03", "2024-04"], False)
    assert new == ["2024-03"]
    assert redo == ["2024-01"]  # 2024-03 is already new; 2024-04 is not closed


def test_plan_months_recompute_all():
    assert plan_months(["2024-01"], "2024-01", [], True) == (["2024-01"], [])


# --- MERGE ----------------------------------------------------------------------------------


def test_merge_updates_only_changed_rows_and_deletes_only_the_given_months():
    sql = merge_statement(
        "`c`.`g`.`t`",
        "src",
        G.CARTEIRA_POR_SAFRA,
        ("safra", "mes_referencia"),
        months_condition(["2024-01", "2024-02"]),
    )
    assert "ON t.`safra` = s.`safra` AND t.`mes_referencia` = s.`mes_referencia`" in sql
    assert "NOT (t.`saldo_devedor` <=> s.`saldo_devedor`)" in sql
    assert "_processado_em` <=>" not in sql  # the timestamp alone is not a change
    assert sql.endswith(
        "WHEN NOT MATCHED BY SOURCE AND t.mes_referencia IN ('2024-01', '2024-02') THEN DELETE"
    )


def test_merge_without_delete_condition_never_deletes():
    sql = merge_statement("t", "s", G.CONTROLE_GOLD, ("chave",), None)
    assert "DELETE" not in sql


# --- schemas and contracts -------------------------------------------------------------------


@pytest.mark.parametrize("spec", (*G.PIPELINE_TABLES, *G.TASK_TABLES), ids=lambda s: s.name)
def test_every_gold_table_and_column_has_a_comment(spec):
    assert spec.comment.strip()
    assert len(spec.column_names) == len(set(spec.column_names))
    for c in spec.columns:
        assert c.comment.strip(), (spec.name, c.name)


def test_monthly_keys_exist_in_their_tables():
    specs = {s.name: s for s in G.TASK_TABLES}
    for table, keys in G.MONTHLY_KEYS.items():
        assert set(keys) <= set(specs[table].column_names), table
        assert "mes_referencia" in keys


def test_each_product_and_the_reconciliation_have_a_contract_matching_the_schema():
    contracts = {c.produto: c for c in load_contracts()}
    specs = {s.name: s for s in (*G.PRODUCTS, G.RECONCILIACAO, G.CLIENTE_RESUMO)}
    keys = {**G.MONTHLY_KEYS, "cliente_resumo": ("cliente_id",)}
    assert set(contracts) == set(specs)
    for name, spec in specs.items():
        contract = contracts[name]
        assert [(c.nome, c.tipo) for c in contract.colunas] == [
            (c.name, c.type) for c in spec.columns
        ], name
        assert contract.chave == keys[name]
        assert contract.dono and contract.frequencia and contract.regras


def test_checks_built_from_a_contract():
    contract = parse_contract(
        {
            "produto": "p",
            "versao": 1,
            "dono": "x",
            "descricao": "d",
            "frequencia": "f",
            "chave": ["k"],
            "colunas": [
                {"nome": "k", "tipo": "STRING", "obrigatoria": True, "descricao": "a"},
                {"nome": "v", "tipo": "DECIMAL(18, 2)", "obrigatoria": False, "descricao": "b"},
            ],
            "regras": [
                {"nome": "positivo", "descricao": "v >= 0", "expressao": "v >= 0"},
                {"nome": "livre", "descricao": "q", "sql": "SELECT count(*) FROM {gold}.x"},
            ],
        }
    )
    checks = {c.nome: c.sql for c in checks_for(contract, "cat", "sch")}
    assert list(checks) == [
        "schema",
        "nao_vazia",
        "chave_unica",
        "obrigatorias",
        "positivo",
        "livre",
    ]
    assert "('v', 'decimal(18,2)')" in checks["schema"]
    assert "table_schema = 'sch' AND c.table_name = 'p'" in checks["schema"]
    assert checks["obrigatorias"].endswith("WHERE `k` IS NULL")
    assert (
        checks["positivo"]
        == "SELECT count(*) FROM `cat`.`sch`.`p` WHERE NOT coalesce(v >= 0, false)"
    )
    assert checks["livre"] == "SELECT count(*) FROM `cat`.`sch`.x"


def test_a_rule_must_have_exactly_one_kind():
    with pytest.raises(ValueError):
        parse_contract(
            {
                "produto": "p", "versao": 1, "dono": "x", "descricao": "d", "frequencia": "f",
                "chave": ["k"], "colunas": [],
                "regras": [{"nome": "r", "descricao": "d", "expressao": "1", "sql": "x"}],
            }
        )  # fmt: skip


def test_quality_task_raises_when_a_check_fails(monkeypatch):
    """A python_wheel_task ignores the return value: failing must raise."""
    from credit_lakehouse.quality import main as qmain

    class FakeSpark:
        def sql(self, _):
            class R:
                def first(self):
                    return [1]

            return R()

    class Builder:
        def getOrCreate(self):  # noqa: N802 (Spark API name)
            return FakeSpark()

    import pyspark.sql

    monkeypatch.setattr(pyspark.sql.SparkSession, "builder", Builder(), raising=False)
    with pytest.raises(qmain.QualityCheckError, match="FALHOU"):
        qmain.main(["--catalog", "c", "--schema", "s"])


def test_non_empty_check_waits_for_the_contract_condition():
    base = {
        "produto": "p", "versao": 1, "dono": "x", "descricao": "d", "frequencia": "f",
        "chave": ["k"], "colunas": [], "regras": [],
    }  # fmt: skip
    always = {c.nome: c.sql for c in checks_for(parse_contract(base), "c", "s")}
    assert always["nao_vazia"].endswith(
        "WHEN count(*) = 0 AND (true) THEN 1 ELSE 0 END FROM `c`.`s`.`p`"
    )
    cond = parse_contract({**base, "nao_vazia_se": "EXISTS (SELECT 1 FROM {gold}.x)"})
    sql = {c.nome: c.sql for c in checks_for(cond, "c", "s")}["nao_vazia"]
    assert "AND (EXISTS (SELECT 1 FROM `c`.`s`.x))" in sql


def test_every_contract_allows_empty_products_before_the_first_close():
    for contract in load_contracts():
        assert "ultimo_mes_fechado IS NOT NULL" in contract.nao_vazia_se, contract.produto
