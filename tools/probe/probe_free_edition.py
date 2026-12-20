"""Probe which Unity Catalog / platform features work on this Free Edition workspace.

Run from the repo root with the project's CLI profile:

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/probe/probe_free_edition.py

Every probe creates objects whose names start with ``probe_`` and removes them at
the end, even when a probe fails. The output is a JSON report used by ADR 0002.
Groups and service principals are probed separately with the CLI (they need
Marcos's confirmation).
"""

from __future__ import annotations

import json
import sys
import time
import traceback
import uuid

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

SUFFIX = uuid.uuid4().hex[:6]
CATALOG_PROBE = f"probe_catalog_{SUFFIX}"
SCHEMA = f"probe_schema_{SUFFIX}"
TAG_KEY = f"probe_pii_{SUFFIX}"

w = WorkspaceClient()
report: dict[str, dict] = {}
cleanup: list[tuple[str, object]] = []


def warehouse_id() -> str:
    warehouses = list(w.warehouses.list())
    if not warehouses:
        raise RuntimeError("no SQL warehouse found")
    return warehouses[0].id


WAREHOUSE = warehouse_id()


def sql(statement: str) -> list[list]:
    resp = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(resp.status.error.message if resp.status.error else resp.status.state)
    return resp.result.data_array if resp.result and resp.result.data_array else []


def probe(name: str):
    def wrap(fn):
        try:
            evidence = fn()
            report[name] = {"result": "funciona", "evidence": evidence}
        except Exception as exc:  # noqa: BLE001 - we want every failure in the report
            report[name] = {
                "result": "não funciona",
                "evidence": f"{type(exc).__name__}: {str(exc)[:500]}",
            }
            traceback.print_exc(file=sys.stderr)
        return fn

    return wrap


def default_catalog() -> str:
    rows = sql("SELECT current_catalog()")
    return rows[0][0]


BASE_CATALOG = default_catalog()
FQ_SCHEMA = f"{BASE_CATALOG}.{SCHEMA}"
sql(f"CREATE SCHEMA IF NOT EXISTS {FQ_SCHEMA}")
cleanup.append(("sql", f"DROP SCHEMA IF EXISTS {FQ_SCHEMA} CASCADE"))
sql(
    f"CREATE TABLE {FQ_SCHEMA}.clientes AS SELECT * FROM VALUES "
    "(1, '529.982.247-25', 3000.0, '0001'), (2, '111.444.777-35', 15000.0, '0002') "
    "AS t(cliente_id, cpf, renda, agencia)"
)


@probe("criar_catalogo")
def _():
    sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_PROBE}")
    cleanup.append(("sql", f"DROP CATALOG IF EXISTS {CATALOG_PROBE} CASCADE"))
    sql(f"CREATE SCHEMA {CATALOG_PROBE}.s")
    return f"CREATE CATALOG {CATALOG_PROBE} + CREATE SCHEMA ok (default catalog: {BASE_CATALOG})"


@probe("column_mask")
def _():
    sql(
        f"CREATE FUNCTION {FQ_SCHEMA}.mask_cpf(cpf STRING) RETURN "
        "CASE WHEN is_account_group_member('admins') THEN cpf ELSE '***.***.***-**' END"
    )
    sql(f"ALTER TABLE {FQ_SCHEMA}.clientes ALTER COLUMN cpf SET MASK {FQ_SCHEMA}.mask_cpf")
    rows = sql(f"SELECT cpf FROM {FQ_SCHEMA}.clientes ORDER BY cliente_id")
    return f"SET MASK ok; query returned {rows}"


@probe("row_filter")
def _():
    sql(f"CREATE FUNCTION {FQ_SCHEMA}.only_0001(agencia STRING) RETURN agencia = '0001'")
    sql(f"ALTER TABLE {FQ_SCHEMA}.clientes SET ROW FILTER {FQ_SCHEMA}.only_0001 ON (agencia)")
    rows = sql(f"SELECT count(*) FROM {FQ_SCHEMA}.clientes")
    sql(f"ALTER TABLE {FQ_SCHEMA}.clientes DROP ROW FILTER")
    return f"SET ROW FILTER ok; visible rows with filter = {rows[0][0]} (of 2)"


@probe("governed_tags_abac")
def _():
    from databricks.sdk.service.tags import TagPolicy

    w.tag_policies.create_tag_policy(TagPolicy(tag_key=TAG_KEY, description="probe"))
    cleanup.append(("tag_policy", TAG_KEY))
    time.sleep(30)  # let the new governed tag propagate before using it in a policy
    sql(f"ALTER TABLE {FQ_SCHEMA}.clientes ALTER COLUMN renda SET TAGS ('{TAG_KEY}' = '')")
    sql(f"CREATE FUNCTION {FQ_SCHEMA}.mask_num(v DOUBLE) RETURN CAST(NULL AS DOUBLE)")
    sql(
        f"CREATE POLICY probe_policy ON SCHEMA {FQ_SCHEMA} "
        f"COLUMN MASK {FQ_SCHEMA}.mask_num TO `account users` "
        f"FOR TABLES MATCH COLUMNS has_tag('{TAG_KEY}') AS c ON COLUMN c"
    )
    rows = sql(f"SELECT renda FROM {FQ_SCHEMA}.clientes ORDER BY cliente_id")
    sql(f"DROP POLICY probe_policy ON SCHEMA {FQ_SCHEMA}")
    return f"tag policy + SET TAGS + CREATE POLICY ok; renda now {rows}"


@probe("metric_views")
def _():
    errors = []
    for version in ("1.1", "0.1"):
        try:
            sql(
                f"CREATE OR REPLACE VIEW {FQ_SCHEMA}.mv_clientes WITH METRICS LANGUAGE YAML AS $$\n"
                f"version: {version}\n"
                f"source: {FQ_SCHEMA}.clientes\n"
                "dimensions:\n  - name: agencia\n    expr: agencia\n"
                "measures:\n  - name: renda_total\n    expr: SUM(renda)\n$$"
            )
            rows = sql(
                f"SELECT agencia, MEASURE(renda_total) FROM {FQ_SCHEMA}.mv_clientes "
                "GROUP BY agencia"
            )
            return f"metric view (YAML version {version}) ok; {rows}"
        except Exception as exc:  # noqa: BLE001
            errors.append(f"v{version}: {exc}")
    raise RuntimeError(" | ".join(errors))


@probe("system_tables_billing")
def _():
    rows = sql("SELECT count(*) FROM system.billing.usage")
    return f"system.billing.usage readable, {rows[0][0]} rows"


@probe("system_tables_lakeflow")
def _():
    rows = sql("SELECT count(*) FROM system.lakeflow.jobs")
    return f"system.lakeflow.jobs readable, {rows[0][0]} rows"


@probe("genie_agent")
def _():
    from databricks.sdk.service import genieagents as g

    resources_cls = g.GenieAgentResources
    resource_fields = resources_cls.__dataclass_fields__
    table = g.GenieAgentTable(identifier=f"{FQ_SCHEMA}.clientes", description="probe")
    resources = resources_cls(tables=[table]) if "tables" in resource_fields else resources_cls()
    agent = w.genie_agents.create_genie_agent(
        g.GenieAgent(
            display_name=f"probe-genie-{SUFFIX}",
            warehouse_id=WAREHOUSE,
            definition=g.GenieAgentDefinition(
                resources=resources,
                instructions=g.GenieAgentInstructions(
                    text_instruction=g.GenieAgentTextInstruction(
                        id=uuid.uuid4().hex, content="Renda está em reais por mês."
                    )
                ),
            ),
        )
    )
    cleanup.append(("genie_agent", agent.name))
    return f"Genie Agent with text instruction created: {agent.name}"


for kind, target in reversed(cleanup):
    try:
        if kind == "sql":
            sql(target)
        elif kind == "tag_policy":
            w.tag_policies.delete_tag_policy(target)
        elif kind == "genie_agent":
            w.genie_agents.delete_genie_agent(target)
    except Exception as exc:  # noqa: BLE001
        print(f"cleanup failed for {kind} {target}: {exc}", file=sys.stderr)

print(json.dumps(report, indent=2, ensure_ascii=False))
