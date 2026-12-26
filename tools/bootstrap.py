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
- grants for the CI service principal (stage 5, ADR 0011: also CREATE SCHEMA on the registered
  Lakebase catalogs and CAN MANAGE on the project, for the synced table and the app);
- (stage 4, ADR 0010) account groups ``analistas`` and ``engenharia`` (the person
  running this script joins ``engenharia``), the governed tag ``pii`` and the catalog
  grants of the two groups.

Groups go through the **account** SCIM API, reached from the workspace host
(``/api/2.0/account/scim/v2/Groups``): groups made with the workspace API are
workspace-local, and Unity Catalog does not see them (GRANT fails with
PRINCIPAL_DOES_NOT_EXIST, seen on 2026-12-20). A new member takes a few minutes to
show up in ``is_account_group_member``.

Not automatable: the CI service principal needs ASSIGN on the governed tag ``pii``
to tag columns, and the docs offer only the UI for that (Catalog > Govern > Governed
Tags > pii > Permissions).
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
ACCOUNT_GROUPS = "/api/2.0/account/scim/v2/Groups"
PII_TAG = "pii"
PII_VALUES = ("cpf", "renda")
# Catalog grants of the groups (the Gold schema grant to analistas is in the bundle).
GROUP_GRANTS = {
    "dev": {
        "engenharia": "ALL PRIVILEGES",
        "analistas": "USE CATALOG",
    },
    "prod": {
        "engenharia": "USE CATALOG, USE SCHEMA, SELECT",
        "analistas": "USE CATALOG",
    },
}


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


def ensure_ci_manages_project(w: WorkspaceClient, application_id: str) -> None:
    """Adding a Lakebase database to an app requires CAN MANAGE on the project."""
    log(f"CAN_MANAGE on project {PROJECT} for the CI service principal")
    w.api_client.do(
        "PATCH",
        f"/api/2.0/permissions/database-projects/{PROJECT}",
        body={
            "access_control_list": [
                {"service_principal_name": application_id, "permission_level": "CAN_MANAGE"}
            ]
        },
    )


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


def ensure_account_group(w: WorkspaceClient, name: str, member_id: str | None = None) -> None:
    found = w.api_client.do(
        "GET", ACCOUNT_GROUPS, query={"filter": f'displayName eq "{name}"'}
    ).get("Resources", [])
    if not found:
        log(f"creating account group {name}")
        body = {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"], "displayName": name}
        if member_id:
            body["members"] = [{"value": member_id}]
        w.api_client.do("POST", ACCOUNT_GROUPS, body=body)
        return
    log(f"account group {name} exists")
    group = w.api_client.do("GET", f"{ACCOUNT_GROUPS}/{found[0]['id']}")
    members = {m["value"] for m in group.get("members", [])}
    if member_id and member_id not in members:
        log(f"adding {member_id} to {name}")
        w.api_client.do(
            "PATCH",
            f"{ACCOUNT_GROUPS}/{found[0]['id']}",
            body={
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "add", "path": "members", "value": [{"value": member_id}]}],
            },
        )


def ensure_pii_tag(w: WorkspaceClient) -> None:
    from databricks.sdk.service.tags import TagPolicy, Value

    try:
        w.tag_policies.get_tag_policy(PII_TAG)
        log(f"governed tag {PII_TAG} exists")
    except NotFound:
        log(f"creating governed tag {PII_TAG}")
        w.tag_policies.create_tag_policy(
            TagPolicy(
                tag_key=PII_TAG,
                description="Personal data (LGPD): which kind, cpf or renda",
                values=[Value(name=v) for v in PII_VALUES],
            )
        )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ci-sp-application-id", required=True)
    args = parser.parse_args()
    sp = args.ci_sp_application_id

    w = WorkspaceClient()
    warehouse = next(iter(w.warehouses.list())).id

    ensure_project(w)
    ensure_ci_manages_project(w, sp)
    ensure_account_group(w, "analistas")
    ensure_account_group(w, "engenharia", w.current_user.me().id)
    ensure_pii_tag(w)
    for env, (branch, catalog, lakebase_catalog) in ENVIRONMENTS.items():
        log(f"--- {env}")
        ensure_branch(w, branch)
        ensure_ci_role(w, branch, sp)
        sql(
            w, warehouse, f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'credit-lakehouse {env}'"
        )
        sql(w, warehouse, f"GRANT ALL PRIVILEGES ON CATALOG {catalog} TO `{sp}`")
        # ABAC policies need MANAGE, which ALL PRIVILEGES does not include.
        sql(w, warehouse, f"GRANT MANAGE ON CATALOG {catalog} TO `{sp}`")
        for group, privileges in GROUP_GRANTS[env].items():
            sql(w, warehouse, f"GRANT {privileges} ON CATALOG {catalog} TO `{group}`")
        ensure_lakebase_catalog(w, branch, lakebase_catalog)
        sql(
            w,
            warehouse,
            # The sincronizar_app task creates the schema and, as its owner, the synced
            # table (ADR 0011). CREATE TABLE is refused on a Lakebase catalog
            # (PRIVILEGE_NOT_APPLICABLE_TO_ENTITY, seen on 2026-12-26).
            "GRANT USE CATALOG, USE SCHEMA, SELECT, CREATE SCHEMA "
            f"ON CATALOG {lakebase_catalog} TO `{sp}`",
        )
    log("done")


if __name__ == "__main__":
    main()
