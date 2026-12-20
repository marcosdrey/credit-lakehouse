"""Shared helpers for the acceptance tests, which run against the dev workspace.

Each test works on a disposable copy of everything: a ``tmp_accept_*`` Postgres
schema on the Lakebase ``dev`` branch and a ``tmp_accept_*`` Unity Catalog schema with
its own volumes. The deployed job is pointed at them through job parameters, and
everything is dropped at the end.
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import time
import uuid
from dataclasses import dataclass

import pytest

ENDPOINT = "projects/credit-core/branches/dev/endpoints/primary"
DATABASE = "databricks_postgres"
CATALOG = "credit_dev"
LAKEBASE_CATALOG = "credit_core_dev"
SEED = "42"


def bundle_job_id(key: str = "diario") -> int:
    out = subprocess.run(
        ["databricks", "bundle", "summary", "-t", "dev", "-o", "json"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return int(json.loads(out)["resources"]["jobs"][key]["id"])


@pytest.fixture(scope="session")
def workspace():
    if not (os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST")):
        pytest.skip("needs Databricks credentials")
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


@dataclass
class Disposable:
    """One isolated environment: Lakebase schema + UC schema with one volume.

    One volume (with landing/ and autoloader/ folders) instead of two: the Free Edition
    metastore allows only 50 volumes in total, shared with every other project.
    """

    workspace: object
    name: str
    job_id: int
    with_volume: bool = True

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{CATALOG}/{self.name}/dados/landing"

    def params(self, **extra: str) -> dict[str, str]:
        return {
            "schema": self.name,
            "bronze_schema": self.name,
            "landing_path": self.landing_path,
            "autoloader_path": f"/Volumes/{CATALOG}/{self.name}/dados/autoloader",
            "seed": SEED,
            **extra,
        }

    def run_job(self, only: list[str] | None = None, **extra: str):
        """Run the deployed job (or only some of its tasks) and wait for it."""
        kwargs = {"job_id": self.job_id, "job_parameters": self.params(**extra)}
        if only:
            kwargs["only"] = only
        run = self.workspace.jobs.run_now(**kwargs).result()
        assert run.state.result_state.value == "SUCCESS", run.state
        return run

    def sql(self, statement: str) -> list[list]:
        return run_sql(self.workspace, statement)

    def create(self) -> None:
        from databricks.sdk.service.catalog import VolumeType

        w = self.workspace
        w.schemas.create(name=self.name, catalog_name=CATALOG, comment="acceptance test")
        if self.with_volume:
            w.volumes.create(
                catalog_name=CATALOG,
                schema_name=self.name,
                name="dados",
                volume_type=VolumeType.MANAGED,
            )

    def drop(self) -> None:
        """Drop both copies; tolerant of a copy that was never created."""
        from databricks.sdk.errors import NotFound

        from generator import lakebase

        try:
            with lakebase.connect(ENDPOINT, DATABASE) as conn:
                lakebase.drop_schema(conn, self.name)
        finally:
            with contextlib.suppress(NotFound):
                self.workspace.schemas.delete(f"{CATALOG}.{self.name}", force=True)


def run_sql(w, statement: str) -> list[list]:
    from databricks.sdk.service.sql import StatementState

    warehouse = next(iter(w.warehouses.list())).id
    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    assert resp.status.state == StatementState.SUCCEEDED, (statement, resp.status.error)
    return resp.result.data_array or [] if resp.result else []


@pytest.fixture(scope="module")
def disposable(workspace):
    env = Disposable(workspace, f"tmp_accept_{uuid.uuid4().hex[:6]}", bundle_job_id())
    env.create()
    try:
        yield env
    finally:
        env.drop()
