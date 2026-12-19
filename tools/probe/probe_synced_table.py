"""Probe: can a Delta table be synced into Lakebase (synced table) on Free Edition?

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/probe/probe_synced_table.py

Creates a tiny Delta table in ``credit_dev.probe_sync_<id>``, syncs it (SNAPSHOT)
into the Lakebase ``dev`` branch, reads it back through Postgres and removes
everything at the end. Result goes to ADR 0002.
"""

from __future__ import annotations

import json
import time
import uuid

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import postgres as pg
from databricks.sdk.service.sql import StatementState

from generator import lakebase

SUFFIX = uuid.uuid4().hex[:6]
SCHEMA = f"probe_sync_{SUFFIX}"
SOURCE = f"credit_dev.{SCHEMA}.produtos"
SYNCED = f"credit_core_dev.{SCHEMA}.produtos_sync"
BRANCH = "projects/credit-core/branches/dev"
ENDPOINT = f"{BRANCH}/endpoints/primary"

w = WorkspaceClient()
WAREHOUSE = next(iter(w.warehouses.list())).id


def sql(statement: str) -> None:
    resp = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(resp.status.error.message)


report: dict[str, str] = {}
try:
    sql(f"CREATE SCHEMA credit_dev.{SCHEMA}")
    sql(
        f"CREATE TABLE {SOURCE} (codigo STRING NOT NULL, nome STRING, "
        "CONSTRAINT produtos_pk PRIMARY KEY (codigo)) "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    sql(f"INSERT INTO {SOURCE} VALUES ('CONSIGNADO', 'Consignado'), ('VEICULO', 'Veículo')")
    started = time.time()
    w.postgres.create_synced_table(
        synced_table=pg.SyncedTable(
            spec=pg.SyncedTableSyncedTableSpec(
                source_table_full_name=SOURCE,
                primary_key_columns=["codigo"],
                branch=BRANCH,
                postgres_database="databricks_postgres",
                create_database_objects_if_missing=True,
                scheduling_policy=pg.SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy.SNAPSHOT,
                new_pipeline_spec=pg.NewPipelineSpec(
                    storage_catalog="credit_dev", storage_schema=SCHEMA
                ),
            )
        ),
        synced_table_id=SYNCED,
    ).wait()
    rows = None
    for _ in range(60):  # the initial snapshot runs in a pipeline; wait for it
        try:
            with lakebase.connect(ENDPOINT, "databricks_postgres") as conn:
                rows = conn.execute(
                    f'SELECT codigo, nome FROM "{SCHEMA}".produtos_sync ORDER BY 1'
                ).fetchall()
            if rows:
                break
        except Exception:  # noqa: BLE001 - table appears only after the snapshot
            pass
        time.sleep(10)
    if not rows:
        raise RuntimeError("synced table created but no rows arrived in Postgres")
    report["synced_table"] = (
        f"funciona: {SOURCE} -> Postgres {SCHEMA}.produtos_sync em "
        f"{time.time() - started:.0f}s; linhas {rows}"
    )
except Exception as exc:  # noqa: BLE001
    report["synced_table"] = f"não funciona: {type(exc).__name__}: {str(exc)[:500]}"
finally:
    for step in (
        lambda: w.postgres.delete_synced_table(f"synced_tables/{SYNCED}").wait(),
        lambda: sql(f"DROP SCHEMA IF EXISTS credit_dev.{SCHEMA} CASCADE"),
    ):
        try:
            step()
        except Exception as exc:  # noqa: BLE001
            print(f"cleanup: {exc}")
    try:
        with lakebase.connect(ENDPOINT, "databricks_postgres") as conn:
            lakebase.drop_schema(conn, SCHEMA)
    except Exception as exc:  # noqa: BLE001
        print(f"cleanup postgres: {exc}")

print(json.dumps(report, indent=2, ensure_ascii=False))
