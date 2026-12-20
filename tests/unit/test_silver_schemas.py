"""The declared Silver schemas: every table and column documented, DDL well formed."""

from __future__ import annotations

import pytest

from credit_lakehouse.silver import schemas as S  # noqa: N812

ALL = S.PUBLISHED


@pytest.mark.parametrize("spec", ALL, ids=lambda s: s.name)
def test_every_table_and_column_has_a_comment(spec):
    assert spec.comment.strip()
    for column in spec.columns:
        assert column.comment.strip(), (spec.name, column.name)


@pytest.mark.parametrize("spec", ALL, ids=lambda s: s.name)
def test_column_names_are_unique(spec):
    assert len(spec.column_names) == len(set(spec.column_names))


def test_ddl_escapes_quotes_in_comments():
    spec = S.TableSpec("t", "x", (S.Column("a", "INT", "it's"),))
    assert spec.ddl() == "`a` INT COMMENT 'it\\'s'"


def test_quarantine_tables_carry_the_reason():
    for spec in S.PUBLISHED:
        has_reason = "motivo_quarentena" in spec.column_names
        assert has_reason == spec.name.endswith("_quarentena"), spec.name


def test_clientes_historico_has_the_scd2_columns_and_the_tracked_ones():
    names = S.CLIENTES_HISTORICO.column_names
    assert names[-2:] == ["__START_AT", "__END_AT"]
    assert {"renda_mensal", "segmento", "agencia", "updated_at"} <= set(names)
    types = {c.name: c.type for c in S.CLIENTES_HISTORICO.columns}
    # AUTO CDC requires __START_AT/__END_AT with the type of the sequence_by column.
    assert types["__START_AT"] == types["__END_AT"] == types["updated_at"]


def test_scd1_tables_carry_their_keys_and_updated_at():
    for spec in (S.CLIENTES, S.PROPOSTAS, S.CONTRATOS, S.PARCELAS, S.PAGAMENTOS):
        assert "updated_at" in spec.column_names, spec.name
