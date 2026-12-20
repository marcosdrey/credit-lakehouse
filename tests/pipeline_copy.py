"""A disposable copy of the deployed Silver pipeline, writing to a test schema.

A pipeline's target schema and configuration are fixed in its definition, so a test
cannot point the deployed one at a disposable schema. Instead it creates a new
pipeline with the same code (the libraries and root folder the bundle uploaded), one
disposable schema as Bronze and another as Silver and Gold, runs it and deletes it.
Bronze and Silver must differ: silver.propostas reads bronze.propostas, and with the
same schema the pipeline would read its own output (a cycle in the graph).

Free Edition allows one active pipeline per type: the copy must not run while the
dev pipeline is updating (the tests run it only when the job is idle).
"""

from __future__ import annotations

import contextlib
import json
import subprocess
import time
import uuid
from dataclasses import dataclass

CATALOG = "credit_dev"
EVENT_LOG = "_event_log_silver"


def deployed_pipeline_id(key: str = "pipeline_silver") -> str:
    out = subprocess.run(
        ["databricks", "bundle", "summary", "-t", "dev", "-o", "json"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)["resources"]["pipelines"][key]["id"]


@dataclass
class PipelineCopy:
    workspace: object
    pipeline_id: str
    schema: str

    def run(self, timeout_s: int = 1800) -> None:
        """Start one triggered update and wait; fail with the pipeline's own error."""
        from databricks.sdk.service.pipelines import UpdateInfoState

        update_id = self.workspace.pipelines.start_update(self.pipeline_id).update_id
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            state = self.workspace.pipelines.get_update(self.pipeline_id, update_id).update.state
            if state == UpdateInfoState.COMPLETED:
                return
            if state in (UpdateInfoState.FAILED, UpdateInfoState.CANCELED):
                raise AssertionError(f"pipeline update {state}: {self.last_error()}")
            time.sleep(10)
        raise TimeoutError(f"pipeline update {update_id} still running after {timeout_s}s")

    def last_error(self) -> str:
        for ev in self.workspace.pipelines.list_pipeline_events(self.pipeline_id, max_results=50):
            if ev.level and ev.level.value == "ERROR":
                exceptions = ev.error.exceptions if ev.error else []
                details = [f"{x.class_name}: {x.message}" for x in exceptions]
                return f"{ev.message} {details}"[:3000]
        return "no error event"


@contextlib.contextmanager
def pipeline_copy(
    workspace, bronze_schema: str, schema: str, source_pipeline_id: str | None = None
):
    """Yield a PipelineCopy reading ``bronze_schema`` and writing ``schema``; delete it after."""
    from databricks.sdk.service.pipelines import EventLogSpec

    from credit_lakehouse.governance.main import Layout, apply
    from tests.acceptance.conftest import run_sql

    source = workspace.pipelines.get(source_pipeline_id or deployed_pipeline_id()).spec
    # dim_cliente calls the mask and filter functions (stage 4): create them first.
    apply(
        lambda stmt: run_sql(workspace, stmt),
        Layout(CATALOG, schema, bronze_schema, schema, schema),
        "setup",
    )
    created = workspace.pipelines.create(
        name=f"tmp-silver-{schema}-{uuid.uuid4().hex[:4]}",
        catalog=CATALOG,
        schema=schema,
        serverless=True,
        development=True,
        root_path=source.root_path,
        libraries=source.libraries,
        configuration={
            "credit.catalog": CATALOG,
            "credit.bronze_schema": bronze_schema,
            "credit.silver_schema": schema,
            "credit.gold_schema": schema,
            "credit.governance_schema": schema,
        },
        event_log=EventLogSpec(catalog=CATALOG, schema=schema, name=EVENT_LOG),
        allow_duplicate_names=True,
    )
    try:
        yield PipelineCopy(workspace, created.pipeline_id, schema)
    finally:
        workspace.pipelines.delete(created.pipeline_id)


def expectation_metrics(run_sql, schema: str) -> dict[tuple[str, str], tuple[int, int]]:
    """(dataset, expectation) -> (passed, failed), summed over every update so far.

    The event log names a dataset by its full name (catalog.schema.table), even a private
    one; the key here uses only the table name.
    """
    rows = run_sql(
        f"""
        SELECT e.dataset, e.name, sum(e.passed_records), sum(e.failed_records)
        FROM (
          SELECT explode(from_json(details:flow_progress:data_quality:expectations,
            'array<struct<name: string, dataset: string, passed_records: bigint,
                          failed_records: bigint>>')) AS e
          FROM {CATALOG}.{schema}.{EVENT_LOG}
          WHERE event_type = 'flow_progress'
        )
        GROUP BY 1, 2
        """
    )
    return {(d.rsplit(".", 1)[-1], n): (int(p), int(f)) for d, n, p, f in rows}
