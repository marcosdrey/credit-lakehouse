"""Stage 4 "done when": the slowest query got faster (query profile evidence), and the
CPF mask works by group.

1. Performance: reads ``docs/evidencias/etapa-4-desempenho.json`` (written by
   ``tools/perf/benchmark.py``, metrics from the Query History API) and checks that the
   slowest query of the baseline is faster at the end and reads fewer files and bytes.
2. Masks, on the ``dim_cliente`` the deployed dev bundle publishes:
   - run as the CI service principal (the CD workflow), an identity **outside**
     ``engenharia``: CPF/CNPJ comes masked and income comes NULL;
   - run as a member of ``engenharia`` (locally): both come in clear.
   Each identity checks its own case and skips the other, so the two runs together
   prove the mask by group (evidence in docs/evidencias/etapa-4.md).
3. Row filter: maps the current identity to two branches only (``origem = 'teste'``
   rows in ``governanca.acesso_agencia``) and checks that ``dim_cliente`` returns only
   those; then puts the mapping back and checks every branch is visible again.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_4.py \
        -m acceptance -s
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from tests.acceptance.conftest import CATALOG, bundle_job_id, bundle_resources, run_sql

pytestmark = pytest.mark.acceptance

EVIDENCE = Path(__file__).resolve().parents[2] / "docs" / "evidencias" / "etapa-4-desempenho.json"
BASELINE, FINAL = "antes", "depois"
ENGINEERING = "engenharia"


# --- 1. performance ------------------------------------------------------------------------


def evidence() -> dict:
    assert EVIDENCE.exists(), "run tools/perf/benchmark.py first"
    return json.loads(EVIDENCE.read_text("utf-8"))


def test_slowest_query_got_faster_with_less_data_read():
    data = evidence()["medicoes"]
    before, after = data[BASELINE]["consultas"], data[FINAL]["consultas"]
    slowest = max(before, key=lambda q: before[q]["tempo_mediano_ms"])
    b, a = before[slowest], after[slowest]
    print(f"\nslowest: {slowest} {b['tempo_mediano_ms']} ms -> {a['tempo_mediano_ms']} ms")
    assert a["tempo_mediano_ms"] < b["tempo_mediano_ms"], slowest
    assert a["mediana"]["read_files_count"] < b["mediana"]["read_files_count"], slowest
    assert a["mediana"]["read_bytes"] < b["mediana"]["read_bytes"], slowest
    assert not a["mediana"]["result_from_cache"]


def test_no_query_got_meaningfully_slower():
    data = evidence()["medicoes"]
    before, after = data[BASELINE]["consultas"], data[FINAL]["consultas"]
    for name, b in before.items():
        # 25% of slack: below ~1 s the warehouse's own noise is of that order
        assert after[name]["tempo_mediano_ms"] <= b["tempo_mediano_ms"] * 1.25, name


# --- 2 and 3. governance on the deployed dev bundle ------------------------------------------


@pytest.fixture(scope="module")
def deployed(workspace):
    schemas = bundle_resources()["schemas"]
    gold, gov = schemas["gold"]["name"], schemas["governanca"]["name"]
    sql = lambda s: run_sql(workspace, s)  # noqa: E731
    me = sql("SELECT current_user()")[0][0]
    member = sql(f"SELECT is_account_group_member('{ENGINEERING}')")[0][0] == "true"
    rows = sql(f"SELECT count(*) FROM {CATALOG}.{gold}.dim_cliente WHERE sk_cliente >= 0")
    if int(rows[0][0]) == 0:
        pytest.skip("dim_cliente is empty: run the dev job first")
    return {"w": workspace, "sql": sql, "gold": gold, "gov": gov, "me": me, "member": member}


def customers(d) -> list[list]:
    return d["sql"](
        f"SELECT cpf_cnpj, renda_mensal FROM {CATALOG}.{d['gold']}.dim_cliente "
        "WHERE sk_cliente >= 0"
    )


def test_cpf_is_masked_outside_the_group(deployed):
    if deployed["member"]:
        pytest.skip(f"{deployed['me']} is in {ENGINEERING}: the CD run checks this case")
    rows = customers(deployed)
    print(f"\n{deployed['me']} (outside {ENGINEERING}) sees, e.g.: {rows[:2]}")
    assert all(re.fullmatch(r"\*{9}\d{2}|\*{12}\d{2}", cpf) for cpf, _ in rows)
    assert all(renda is None for _, renda in rows)


def test_cpf_is_clear_inside_the_group(deployed):
    if not deployed["member"]:
        pytest.skip(f"{deployed['me']} is outside {ENGINEERING}: a local run checks this case")
    rows = customers(deployed)
    sample = [r[0][:3] + "..." for r in rows[:2]]
    print(f"\n{deployed['me']} (in {ENGINEERING}) sees, e.g.: {sample}")
    assert all(re.fullmatch(r"\d{11}|\d{14}", cpf) for cpf, _ in rows)
    assert all(renda is not None for _, renda in rows)


def test_row_filter_returns_only_the_mapped_branches(deployed):
    from credit_lakehouse.governance import policies as P  # noqa: N812

    w, sql, me = deployed["w"], deployed["sql"], deployed["me"]
    active = list(w.jobs.list_runs(job_id=bundle_job_id(), active_only=True))
    if active:
        pytest.skip("the dev job is running: the mapping must not change under it")
    dim = f"{CATALOG}.{deployed['gold']}.dim_cliente"
    access = f"{CATALOG}.{deployed['gov']}.{P.ACCESS_TABLE}"
    everything = {r[0] for r in sql(f"SELECT DISTINCT agencia FROM {dim}")}
    assert len(everything) > 2, everything
    chosen = sorted(a for a in everything if a)[:2]
    try:
        # The identity's own '*' row (put there by the governanca task) is replaced by
        # two branches; user rows take precedence over the rows of their groups.
        sql(f"DELETE FROM {access} WHERE principal = '{me}'")
        sql(
            f"INSERT INTO {access} VALUES ('{me}', '{chosen[0]}', 'teste', 'test_etapa_4'), "
            f"('{me}', '{chosen[1]}', 'teste', 'test_etapa_4')"
        )
        seen = {r[0] for r in sql(f"SELECT DISTINCT agencia FROM {dim}")}
        print(f"\nmapped {chosen}: dim_cliente returns branches {sorted(seen)}")
        assert seen == set(chosen)
    finally:
        sql(f"DELETE FROM {access} WHERE origem = 'teste'")
        sql(P.access_rows_merge(CATALOG, deployed["gov"], me))
    assert {r[0] for r in sql(f"SELECT DISTINCT agencia FROM {dim}")} == everything


def test_pii_tags_and_abac_policies_are_in_place(deployed):
    schemas = bundle_resources()["schemas"]
    bronze = schemas["bronze"]["name"]
    tags = deployed["sql"](
        f"SELECT schema_name, table_name, column_name, tag_value "
        f"FROM {CATALOG}.information_schema.column_tags WHERE tag_name = 'pii' "
        f"AND schema_name IN ('{bronze}', '{deployed['gold']}')"
    )
    tagged = {(s, t, c): v for s, t, c, v in tags}
    assert tagged[(bronze, "clientes", "cpf_cnpj")] == "cpf"
    assert tagged[(bronze, "clientes", "renda_mensal")] == "renda"
    assert tagged[(deployed["gold"], "dim_cliente", "cpf_cnpj")] == "cpf"
    policies = deployed["sql"](f"SHOW POLICIES ON SCHEMA {CATALOG}.{bronze}")
    names = {str(r[0]) for r in policies}
    assert {"mascara_pii_cpf", "mascara_pii_renda"} <= names, policies
