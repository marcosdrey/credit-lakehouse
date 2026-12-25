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


def bundle_resources() -> dict:
    out = subprocess.run(
        ["databricks", "bundle", "summary", "-t", "dev", "-o", "json"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)["resources"]


def bundle_job_id(key: str = "diario") -> int:
    return int(bundle_resources()["jobs"][key]["id"])


def bundle_volume_path(key: str) -> str:
    """Path of a volume deployed by the bundle, e.g. /Volumes/credit_dev/<schema>/arquivos."""
    v = bundle_resources()["volumes"][key]
    return f"/Volumes/{v['catalog_name']}/{v['schema_name']}/{v['name']}"


@pytest.fixture(scope="session")
def workspace():
    if not (os.environ.get("DATABRICKS_CONFIG_PROFILE") or os.environ.get("DATABRICKS_HOST")):
        pytest.skip("needs Databricks credentials")
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


@dataclass
class Disposable:
    """One isolated environment: a Lakebase schema, a UC schema for the Bronze tables,
    and ``_tests/<name>`` folders inside the volumes the bundle already deployed.

    No volume is created: the Free Edition metastore allows 50 volumes in total, shared
    with every other project, and dropped volumes keep counting for a while.
    """

    workspace: object
    name: str
    job_id: int
    with_files: bool = True
    silver_schema: str = ""  # set by the sandbox: Silver and Gold of the job copy

    @property
    def landing_path(self) -> str:
        return f"{bundle_volume_path('arquivos')}/_tests/{self.name}"

    @property
    def autoloader_path(self) -> str:
        return f"{bundle_volume_path('autoloader')}/_tests/{self.name}"

    def params(self, **extra: str) -> dict[str, str]:
        return {
            "schema": self.name,
            "bronze_schema": self.name,
            "landing_path": self.landing_path,
            "autoloader_path": self.autoloader_path,
            "seed": SEED,
            **(
                {
                    "silver_schema": self.silver_schema,
                    "gold_schema": self.silver_schema,
                    "governance_schema": self.silver_schema,
                    # no app reads the sandbox; its agent has a name of its own
                    "app_name": "nenhum",
                    "genie_name": f"Sandbox {self.name}",
                }
                if self.silver_schema
                else {}
            ),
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
        self.workspace.schemas.create(
            name=self.name, catalog_name=CATALOG, comment="acceptance test"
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
            if self.with_files:
                for folder in (self.landing_path, self.autoloader_path):
                    delete_folder(self.workspace, folder)


def delete_folder(w, path: str) -> None:
    """Recursive delete through the Files API (only used on _tests/ folders)."""
    from databricks.sdk.errors import NotFound

    assert "/_tests/" in path, path
    try:
        entries = list(w.files.list_directory_contents(path))
    except NotFound:
        return
    for entry in entries:
        if entry.is_directory:
            delete_folder(w, entry.path.rstrip("/"))
        else:
            with contextlib.suppress(NotFound):
                w.files.delete(entry.path)
    # A folder can vanish by itself once its last file is gone (seen on 2026-12-20).
    with contextlib.suppress(NotFound):
        w.files.delete_directory(path)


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


@pytest.fixture(scope="module")
def sandbox_env(workspace):
    """The persistent sandbox job (tests/sandbox.py), rebuilt from the local code and empty.

    Never dropped: it is emptied at the start of the next run instead.
    """
    from tests.sandbox import identity, prepare

    _, tag = identity(workspace)
    env = Disposable(workspace, f"tmp_sbx_{tag}", 0)
    box = prepare(workspace, env.landing_path, env.autoloader_path)
    env.job_id, env.silver_schema = box.job_id, box.silver_schema
    return env
