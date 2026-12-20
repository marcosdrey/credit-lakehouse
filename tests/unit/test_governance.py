"""Governance SQL (credit_lakehouse.governance): pure string builders, no Spark."""

from __future__ import annotations

import pytest

from credit_lakehouse.gold import schemas as G  # noqa: N812
from credit_lakehouse.governance import policies as P  # noqa: N812
from credit_lakehouse.governance.main import Layout, Report, apply


def test_row_filter_parameter_is_not_shadowed_by_the_mapping_column():
    """An unqualified ``agencia`` inside the subquery would be the mapping's own column."""
    sql = P.row_filter_function("c", "g")
    assert "(agencia_linha STRING)" in sql
    assert "agencia_linha)" in sql
    assert " agencia)" not in sql and "= agencia " not in sql


def test_row_filter_gives_user_rows_precedence_over_group_rows():
    sql = P.row_filter_function("c", "g")
    user_check = sql.index("u.principal = current_user()")
    group_check = sql.index("is_account_group_member(g.principal)")
    assert sql.index("CASE WHEN EXISTS") < user_check < group_check
    assert "'*'" in sql


def test_masks_open_only_to_engineering():
    for build in (P.mask_cpf_function, P.mask_income_function):
        sql = build("c", "g")
        assert "is_account_group_member('engenharia') THEN valor" in sql
        assert sql.startswith("CREATE OR REPLACE FUNCTION `c`.`g`.")
    assert "right(valor, 2)" in P.mask_cpf_function("c", "g")
    assert "CAST(NULL AS DECIMAL(14,2))" in P.mask_income_function("c", "g")


def test_access_merge_keeps_rows_of_other_origins():
    sql = P.access_rows_merge("c", "g", "sp-id")
    assert "('sp-id', '*'," in sql
    assert "WHEN NOT MATCHED BY SOURCE AND t.origem = 'codigo' THEN DELETE" in sql
    assert "t.origem = 'codigo'" in sql.split("WHEN")[0]


def test_abac_policy_excepts_engineering_and_the_job_identity():
    pii = P.PII_COLUMNS[0]
    sql = P.abac_policy("c", "bronze", "gov", pii, "sp-id")
    assert "ON SCHEMA `c`.`bronze`" in sql
    assert "COLUMN MASK `c`.`gov`.`mascara_cpf_cnpj`" in sql
    assert "TO `account users` EXCEPT `engenharia`, `sp-id`" in sql
    assert "has_tag_value('pii', 'cpf') AS c ON COLUMN c" in sql


@pytest.mark.parametrize(
    ("column", "data_type", "tag"),
    [
        ("cpf_cnpj", "string", "cpf"),
        ("cpf_cnpj", "varchar(18)", "cpf"),
        ("renda_mensal", "decimal(14,2)", "renda"),
        ("renda_mensal", "decimal(18,2)", None),  # another type: the mask would not fit
        ("nome", "string", None),
    ],
)
def test_only_columns_of_the_mask_type_are_tagged(column, data_type, tag):
    pii = P.taggable(column, data_type)
    assert (pii.tag_value if pii else None) == tag


def test_abac_never_on_the_gold_schema():
    assert Layout("c", "gov", "b", "s", "g").masked_by_abac == ["b", "s"]
    # sandbox: Silver and Gold in one schema -> only the Bronze gets policies
    assert Layout("c", "s", "b", "s", "s").masked_by_abac == ["b"]


def test_dim_cliente_schema_carries_the_masks():
    ddl = G.DIM_CLIENTE.ddl(masks={"cpf_cnpj": "c.g.mascara_cpf_cnpj"})
    assert "`cpf_cnpj` STRING COMMENT 'Fictional CPF/CNPJ, digits only (PII)' MASK c.g." in ddl
    assert ddl.count(" MASK ") == 1
    with pytest.raises(ValueError, match="not in dim_cliente"):
        G.DIM_CLIENTE.ddl(masks={"nao_existe": "x"})


def test_apply_setup_runs_every_step_in_order():
    executed: list[str] = []

    def fake_sql(stmt: str) -> list:
        executed.append(stmt)
        if stmt.startswith("SELECT current_user()"):
            return [["sp-id"]]
        if "information_schema" in stmt:
            return [
                ["b", "clientes", "cpf_cnpj", "varchar(18)"],
                ["b", "clientes", "renda_mensal", "decimal(14,2)"],
                ["g", "dim_cliente", "cpf_cnpj", "string"],
            ]
        return []

    report = apply(fake_sql, Layout("c", "gov", "b", "s", "g"), "setup")
    assert isinstance(report, Report) and report.identidade == "sp-id"
    kinds = [s.split(" (")[0].split(" `")[0] for s in executed]
    assert kinds.index("CREATE TABLE IF NOT EXISTS") < kinds.index("MERGE INTO")
    assert sum(s.startswith("CREATE OR REPLACE FUNCTION") for s in executed) == 3
    assert report.tags == ["b.clientes.cpf_cnpj=cpf", "b.clientes.renda_mensal=renda",
                           "g.dim_cliente.cpf_cnpj=cpf"]  # fmt: skip
    assert len(report.politicas) == 4  # 2 schemas x 2 kinds, none on the Gold
    assert executed.index(next(s for s in executed if s.startswith("ALTER TABLE"))) < (
        executed.index(next(s for s in executed if "POLICY" in s))
    )


def test_apply_tags_only_tags():
    executed: list[str] = []

    def fake_sql(stmt: str) -> list:
        executed.append(stmt)
        return [["me"]] if stmt.startswith("SELECT current_user()") else []

    apply(fake_sql, Layout("c", "gov", "b", "s", "g"), "tags")
    assert not any("FUNCTION" in s or "POLICY" in s or "MERGE" in s for s in executed)
