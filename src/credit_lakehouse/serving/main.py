"""Entry point of the ``sincronizar_app`` task: Gold -> Lakebase synced table.

    credit-serving --catalog credit_dev --gold-schema gold \
        --lakebase-catalog credit_core_dev --endpoint projects/.../endpoints/primary \
        --database databricks_postgres --app-name credit-consulta-dev

1. create the synced table if it does not exist (the first load starts by itself), or
   start its sync pipeline if it does;
2. wait for the end and fail the task if the sync failed;
3. let the app's service principal read this one table.

Why not a bundle resource: the source must exist when the synced table is created, and
in a new environment the Gold only exists after the first job run (ADR 0011).
SNAPSHOT mode: a month close changes every row, and the docs recommend a snapshot when
more than 10% of the rows change per cycle.
Docs: https://docs.databricks.com/aws/en/oltp/projects/sync-tables
"""

from __future__ import annotations

import argparse
import json
import sys
import time

SOURCE_TABLE = "cliente_resumo"
PRIMARY_KEY = ["cliente_id"]
NO_APP = "nenhum"
TIMEOUT_S = 1200
POLL_S = 10


class SyncError(Exception):
    """The sync pipeline failed or took too long."""


def branch_of(endpoint: str) -> str:
    """projects/p/branches/b/endpoints/e -> projects/p/branches/b."""
    branch, sep, _ = endpoint.partition("/endpoints/")
    if not sep:
        raise ValueError(f"not an endpoint name: {endpoint!r}")
    return branch


def classify(state: str | None) -> str:
    """'pronta', 'falhou' or 'aguardando', from the detailed state of a synced table."""
    state = state or ""
    if "FAILED" in state:
        return "falhou"
    if state in ("SYNCED_TABLE_ONLINE", "SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE"):
        return "pronta"
    return "aguardando"


def wait_until(check, what: str, timeout_s: int = TIMEOUT_S, sleep=time.sleep) -> None:
    """Call ``check`` until it says 'pronta'; raise on 'falhou' or on timeout."""
    waited = 0
    while True:
        status, detail = check()
        if status == "pronta":
            return
        if status == "falhou":
            raise SyncError(f"{what}: {detail}")
        if waited >= timeout_s:
            raise SyncError(f"{what}: still running after {timeout_s}s ({detail})")
        sleep(POLL_S)
        waited += POLL_S


def create(w, synced_id: str, source: str, branch: str, database: str, storage: tuple[str, str]):
    from databricks.sdk.service import postgres as pg

    policy = pg.SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy.SNAPSHOT
    w.postgres.create_synced_table(
        synced_table=pg.SyncedTable(
            spec=pg.SyncedTableSyncedTableSpec(
                source_table_full_name=source,
                primary_key_columns=PRIMARY_KEY,
                branch=branch,
                postgres_database=database,
                create_database_objects_if_missing=True,
                scheduling_policy=policy,
                new_pipeline_spec=pg.NewPipelineSpec(
                    storage_catalog=storage[0], storage_schema=storage[1]
                ),
            )
        ),
        synced_table_id=synced_id,
    ).wait()


def sync(w, synced_id: str, source: str, branch: str, database: str, storage) -> str:
    """Create or refresh the synced table and wait for the data. Returns what it did."""
    from databricks.sdk.errors import NotFound

    name = f"synced_tables/{synced_id}"

    def table_state():
        status = w.postgres.get_synced_table(name).status
        state = status.detailed_state.value if status.detailed_state else None
        return classify(state), f"{state}: {status.message}"

    try:
        table = w.postgres.get_synced_table(name)
    except NotFound:
        create(w, synced_id, source, branch, database, storage)
        wait_until(table_state, synced_id)
        return "criada"

    pipeline_id = table.status.pipeline_id
    update_id = w.pipelines.start_update(pipeline_id).update_id

    def update_state():
        state = w.pipelines.get_update(pipeline_id, update_id).update.state.value
        verdict = {"COMPLETED": "pronta", "FAILED": "falhou", "CANCELED": "falhou"}
        return verdict.get(state, "aguardando"), f"update {update_id} {state}"

    wait_until(update_state, synced_id)
    return "atualizada"


def grant_app(w, endpoint: str, database: str, schema: str, app_name: str) -> str:
    """SELECT on the synced table only, for the app's service principal."""
    from psycopg import sql

    from generator import lakebase

    role = w.apps.get(app_name).service_principal_client_id
    with lakebase.connect(endpoint, database) as conn:
        conn.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(schema), sql.Identifier(role)
            )
        )
        conn.execute(
            sql.SQL("GRANT SELECT ON {} TO {}").format(
                sql.Identifier(schema, SOURCE_TABLE), sql.Identifier(role)
            )
        )
    return role


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="credit-serving")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--lakebase-catalog", required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--app-name", default=NO_APP, help=f"'{NO_APP}' skips the grant")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    # Same schema name on both sides: catalog.gold.t -> Postgres gold.t
    synced_id = f"{args.lakebase_catalog}.{args.gold_schema}.{SOURCE_TABLE}"
    action = sync(
        w,
        synced_id,
        f"{args.catalog}.{args.gold_schema}.{SOURCE_TABLE}",
        branch_of(args.endpoint),
        args.database,
        (args.catalog, args.gold_schema),
    )
    if args.app_name != NO_APP:
        grant_app(w, args.endpoint, args.database, args.gold_schema, args.app_name)
    print(json.dumps({"synced_table": synced_id, "acao": action, "app": args.app_name}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
