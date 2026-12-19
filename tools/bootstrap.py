"""Create the shared, one-of-a-kind infrastructure that the bundle does not own.

Idempotent: every step checks before creating, so it can be re-run at any time
(for example after the Free Edition account is recreated). See ADR 0004.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/bootstrap.py \
        --ci-sp-application-id <application id of credit-lakehouse-ci>

What it creates:
- Lakebase project ``credit-core`` (one per Free Edition account) with branches
  ``production`` (default, used by prod) and ``dev``;
- a Postgres role for the CI service principal on both branches;
- Unity Catalog catalogs ``credit_dev`` and ``credit_prod``;
- read-only UC catalogs ``credit_core_dev`` / ``credit_core_prod`` registered from
  the Lakebase database of each branch;
- grants for the CI service principal.
"""

from __future__ import annotations

import argparse
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service import postgres as pg
from databricks.sdk.service.sql import StatementState

PROJECT = "credit-core"
DATABASE = "databricks_postgres"
ENVIRONMENTS = {
    # env: (lakebase branch, UC catalog, UC catalog registered from Lakebase)
    "dev": ("dev", "credit_dev", "credit_core_dev"),
    "prod": ("production", "credit_prod", "credit_core_prod"),
}
CI_ROLE_ID = "credit-lakehouse-ci"


def log(message: str) -> None:
    print(f"[bootstrap] {message}", flush=True)


def sql(w: WorkspaceClient, warehouse: str, statement: str) -> None:
    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{statement!r}: {resp.status.error.message}")


def ensure_project(w: WorkspaceClient) -> None:
    try:
        w.postgres.get_project(f"projects/{PROJECT}")
        log(f"project {PROJECT} exists")
    except NotFound:
        log(f"creating project {PROJECT}")
        w.postgres.create_project(
            project=pg.Project(spec=pg.ProjectSpec(display_name=PROJECT, pg_version=17)),
            project_id=PROJECT,
        ).wait()


def ensure_branch(w: WorkspaceClient, branch: str) -> None:
    name = f"projects/{PROJECT}/branches/{branch}"
    try:
        w.postgres.get_branch(name)
        log(f"branch {branch} exists")
    except NotFound:
        log(f"creating branch {branch}")
        w.postgres.create_branch(
            parent=f"projects/{PROJECT}",
            branch=pg.Branch(
                spec=pg.BranchSpec(
                    source_branch=f"projects/{PROJECT}/branches/production", no_expiry=True
                )
            ),
            branch_id=branch,
        ).wait()


def ensure_ci_role(w: WorkspaceClient, branch: str, application_id: str) -> None:
    parent = f"projects/{PROJECT}/branches/{branch}"
    try:
        w.postgres.get_role(f"{parent}/roles/{CI_ROLE_ID}")
        log(f"CI role exists on {branch}")
    except NotFound:
        log(f"creating CI role on {branch}")
        w.postgres.create_role(
            parent=parent,
            role=pg.Role(
                spec=pg.RoleRoleSpec(
                    postgres_role=application_id,
                    identity_type=pg.RoleIdentityType.SERVICE_PRINCIPAL,
                    auth_method=pg.RoleAuthMethod.LAKEBASE_OAUTH_V1,
                    membership_roles=[pg.RoleMembershipRole.DATABRICKS_SUPERUSER],
                )
            ),
            role_id=CI_ROLE_ID,
        ).wait()


def ensure_lakebase_catalog(w: WorkspaceClient, branch: str, catalog_id: str) -> None:
    try:
        w.postgres.get_catalog(f"catalogs/{catalog_id}")
        log(f"Lakebase catalog {catalog_id} exists")
    except NotFound:
        log(f"registering {DATABASE}@{branch} as UC catalog {catalog_id}")
        w.postgres.create_catalog(
            catalog=pg.Catalog(
                spec=pg.CatalogCatalogSpec(
                    postgres_database=DATABASE, branch=f"projects/{PROJECT}/branches/{branch}"
                )
            ),
            catalog_id=catalog_id,
        ).wait()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ci-sp-application-id", required=True)
    args = parser.parse_args()
    sp = args.ci_sp_application_id

    w = WorkspaceClient()
    warehouse = next(iter(w.warehouses.list())).id

    ensure_project(w)
    for env, (branch, catalog, lakebase_catalog) in ENVIRONMENTS.items():
        log(f"--- {env}")
        ensure_branch(w, branch)
        ensure_ci_role(w, branch, sp)
        sql(
            w, warehouse, f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'credit-lakehouse {env}'"
        )
        sql(w, warehouse, f"GRANT ALL PRIVILEGES ON CATALOG {catalog} TO `{sp}`")
        ensure_lakebase_catalog(w, branch, lakebase_catalog)
        sql(
            w,
            warehouse,
            f"GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG {lakebase_catalog} TO `{sp}`",
        )
    log("done")


if __name__ == "__main__":
    main()
