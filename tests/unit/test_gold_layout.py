"""Physical layout of the Gold task tables (stage 4): clustering, retention, new columns."""

from __future__ import annotations

from credit_lakehouse.gold import incremental as I  # noqa: N812
from credit_lakehouse.gold import schemas as G  # noqa: N812

RETENTION = dict(G.RETENTION)


def test_fact_is_created_clustered_with_explicit_retention():
    sql = I.create_table_sql("`c`.`g`.`fct_carteira_mensal`", G.FCT_CARTEIRA_MENSAL)
    assert "CLUSTER BY (`mes_referencia`, `sk_produto`)" in sql
    assert "'delta.deletedFileRetentionDuration' = 'interval 7 days'" in sql
    assert "'delta.logRetentionDuration' = 'interval 30 days'" in sql


def test_small_tables_are_not_clustered():
    assert "CLUSTER BY" not in I.create_table_sql("t", G.PARAMETROS_RISCO)


def test_up_to_date_table_needs_nothing():
    spec = G.FCT_CARTEIRA_MENSAL
    changes = I.layout_changes(spec, ["mes_referencia", "sk_produto"], RETENTION, spec.column_names)
    assert changes == []


def test_table_from_before_stage_4_gets_keys_properties_and_the_segment():
    spec = G.FCT_CARTEIRA_MENSAL
    old_columns = [c for c in spec.column_names if c != "segmento"]
    changes = dict(I.layout_changes(spec, [], {}, old_columns))
    assert changes["cluster_by"] == ["mes_referencia", "sk_produto"]
    assert changes["properties"] == RETENTION
    [(column, after)] = changes["add_columns"]
    assert (column.name, after) == ("segmento", "cliente_id")


def test_keys_removed_from_the_code_are_removed_from_the_table():
    spec = G.PARAMETROS_RISCO
    changes = dict(I.layout_changes(spec, ["faixa_atraso"], RETENTION, spec.column_names))
    assert changes == {"cluster_by": []}


def test_clustering_keys_exist_in_their_tables():
    specs = {s.name: s for s in G.TASK_TABLES}
    for table, keys in G.CLUSTER_BY.items():
        assert set(keys) <= set(specs[table].column_names), table
        assert len(keys) <= 4  # liquid clustering takes at most four keys
