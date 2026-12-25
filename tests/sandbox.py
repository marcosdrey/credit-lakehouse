"""A persistent test copy of the whole daily job, rebuilt from the local checkout.

The stage 2 tests copy the *deployed* pipeline (tests/pipeline_copy.py). That is not
enough for an end-to-end test: in CI the deployed code is still the one on ``main``,
not the pull request's. The sandbox does what ``bundle deploy`` does, into places of
its own, so the code under test is exactly the local code:

1. build the wheel (``uv build``) and upload it, with ``src/``, to the sandbox
   workspace folder;
2. read the job and the pipeline from the resolved bundle configuration
   (``databricks bundle validate -t dev -o json``), so tasks, retries, timeouts and
   dependencies are the real ones;
3. create or update the sandbox pipeline (reading the sandbox Bronze, writing the
   sandbox Silver/Gold) and the sandbox job pointing at it, without schedule or e-mail;
4. empty the data: truncate the Lakebase tables and the Delta tables, delete the
   landing files and Auto Loader checkpoints, and full-refresh the pipeline.

Why persistent and not created/dropped per run: the Free Edition metastore holds at
most 500 tables for the whole account, a pipeline schema counts its internal tables
too, and dropped tables keep counting for a while (seen on 2026-12-20, estimated count
504/500). Emptying instead of dropping keeps the count stable. There is one sandbox
per identity (``ci`` for the CI service principal, ``local`` for a person), so the CI
and a local run never share tables.

Free Edition runs one active pipeline per type: do not run the sandbox while the dev
job is updating its pipeline.
"""

from __future__ import annotations

import contextlib
import copy
import io
import json
import re
import subprocess
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = "credit_dev"
UPLOAD_SUFFIXES = {".py", ".csv"}
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
LAKEBASE_TABLES = (
    "eventos_cobranca", "pagamentos", "parcelas", "contratos", "propostas", "clientes",
    "sim_relogio",
)  # fmt: skip


def resolved_bundle() -> dict:
    out = subprocess.run(
        ["databricks", "bundle", "validate", "-t", "dev", "-o", "json"],
        check=True,
        capture_output=True,
        text=True,
        cwd=ROOT,
    ).stdout
    return json.loads(out)["resources"]


def build_wheel(out_dir: Path) -> Path:
    subprocess.run(["uv", "build", "--wheel", "-q", "-o", str(out_dir)], check=True, cwd=ROOT)
    return next(out_dir.glob("*.whl"))


def upload_file(w, local: Path, remote: str) -> None:
    from databricks.sdk.service.workspace import ImportFormat

    w.workspace.mkdirs(remote.rsplit("/", 1)[0])
    w.workspace.upload(
        remote, io.BytesIO(local.read_bytes()), format=ImportFormat.RAW, overwrite=True
    )


def identity(w) -> tuple[str, str]:
    """(user name, short tag): 'ci' for a service principal, 'local' for a person."""
    me = w.current_user.me().user_name
    return me, "ci" if UUID.match(me) else "local"


@dataclass
class Sandbox:
    name: str  # Lakebase schema and Bronze schema
    silver_schema: str  # Silver and Gold
    job_id: int
    pipeline_id: str


def job_settings(job: dict, name: str, pipeline_id: str, wheel: str) -> dict:
    """The resolved job, pointed at the sandbox pipeline and the uploaded wheel."""
    settings = copy.deepcopy(job)
    for key in ("deployment", "edit_mode", "schedule", "email_notifications", "permissions"):
        settings.pop(key, None)
    settings["name"] = name
    settings["tags"] = {"credit_lakehouse": "sandbox"}
    for task in settings["tasks"]:
        if "pipeline_task" in task:
            task["pipeline_task"]["pipeline_id"] = pipeline_id
    for env in settings["environments"]:
        env["spec"]["dependencies"] = [wheel]
    return settings


def _find_pipeline(w, name: str) -> str | None:
    for p in w.pipelines.list_pipelines(filter=f"name LIKE '{name}'"):
        if p.name == name:
            return p.pipeline_id
    return None


def _find_job(w, name: str) -> int | None:
    for j in w.jobs.list(name=name):
        return j.job_id
    return None


def _ensure_schema(w, name: str) -> None:
    from databricks.sdk.errors import NotFound

    try:
        w.schemas.get(f"{CATALOG}.{name}")
    except NotFound:
        w.schemas.create(name=name, catalog_name=CATALOG, comment="credit-lakehouse sandbox")


def _upload_code(w, folder: str) -> str:
    from databricks.sdk.errors import NotFound

    with contextlib.suppress(NotFound):
        w.workspace.delete(folder, recursive=True)
    with tempfile.TemporaryDirectory() as tmp:
        wheel = build_wheel(Path(tmp))
        remote_wheel = f"{folder}/dist/{wheel.name}"
        upload_file(w, wheel, remote_wheel)
    for local in (ROOT / "src").rglob("*"):
        if local.suffix in UPLOAD_SUFFIXES and "__pycache__" not in local.parts:
            upload_file(w, local, f"{folder}/{local.relative_to(ROOT).as_posix()}")
    return remote_wheel


def _upsert_pipeline(w, name: str, folder: str, bronze: str, silver: str, spec: dict) -> str:
    from databricks.sdk.service.pipelines import EventLogSpec, FileLibrary, PipelineLibrary

    libraries = [
        PipelineLibrary(
            file=FileLibrary(path=f"{folder}/src/pipelines/{Path(lib['file']['path']).name}")
        )
        for lib in spec["libraries"]
    ]
    kwargs = dict(
        name=name,
        catalog=CATALOG,
        schema=silver,
        serverless=True,
        development=True,
        root_path=f"{folder}/src",
        libraries=libraries,
        configuration={
            "credit.catalog": CATALOG,
            "credit.bronze_schema": bronze,
            "credit.silver_schema": silver,
            "credit.gold_schema": silver,
            "credit.governance_schema": silver,
        },
        event_log=EventLogSpec(catalog=CATALOG, schema=silver, name="_event_log_silver"),
        allow_duplicate_names=True,
    )
    pipeline_id = _find_pipeline(w, name)
    if pipeline_id is None:
        return w.pipelines.create(**kwargs).pipeline_id
    w.pipelines.update(pipeline_id=pipeline_id, **kwargs)
    return pipeline_id


def _upsert_job(w, settings: dict) -> int:
    job_id = _find_job(w, settings["name"])
    if job_id is None:
        return w.api_client.do("POST", "/api/2.2/jobs/create", body=settings)["job_id"]
    w.api_client.do(
        "POST", "/api/2.2/jobs/reset", body={"job_id": job_id, "new_settings": settings}
    )
    return job_id


def _truncate_lakebase(name: str) -> None:
    from psycopg import sql

    from generator import lakebase
    from tests.acceptance.conftest import DATABASE, ENDPOINT

    with lakebase.connect(ENDPOINT, DATABASE) as conn:
        existing = {
            r[0]
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s",
                (name,),
            ).fetchall()
        }
        tables = [t for t in LAKEBASE_TABLES if t in existing]
        if tables:
            conn.execute(
                sql.SQL("TRUNCATE {}").format(
                    sql.SQL(", ").join(sql.Identifier(name, t) for t in tables)
                )
            )
            conn.commit()


def _truncate_delta(w, schema: str, keep: set[str] | None = None) -> int:
    """Truncate every managed Delta table of ``schema`` except the pipeline's own."""
    from tests.acceptance.conftest import run_sql

    count = 0
    for t in w.tables.list(CATALOG, schema):
        kind = t.table_type.value if t.table_type else ""
        if kind != "MANAGED" or t.pipeline_id or (keep and t.name in keep):
            continue
        run_sql(w, f"TRUNCATE TABLE `{CATALOG}`.`{schema}`.`{t.name}`")
        count += 1
    return count


def _full_refresh(w, pipeline_id: str, timeout_s: int = 1800) -> None:
    from databricks.sdk.service.pipelines import UpdateInfoState

    update_id = w.pipelines.start_update(pipeline_id, full_refresh=True).update_id
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        state = w.pipelines.get_update(pipeline_id, update_id).update.state
        if state == UpdateInfoState.COMPLETED:
            return
        if state in (UpdateInfoState.FAILED, UpdateInfoState.CANCELED):
            raise AssertionError(f"sandbox full refresh {state} (pipeline {pipeline_id})")
        time.sleep(10)
    raise TimeoutError(f"sandbox full refresh still running after {timeout_s}s")


def setup_governance(w, bronze: str, silver: str) -> None:
    """Governance of the sandbox through the SQL warehouse (same code as the job task)."""
    from credit_lakehouse.governance.main import Layout, apply
    from tests.acceptance.conftest import run_sql

    apply(lambda stmt: run_sql(w, stmt), Layout(CATALOG, silver, bronze, silver, silver), "setup")


def prepare(w, landing_path: str, autoloader_path: str) -> Sandbox:
    """Rebuild the sandbox from the local code and leave it empty, ready for a run."""
    from tests.acceptance.conftest import delete_folder

    me, tag = identity(w)
    name = f"tmp_sbx_{tag}"
    silver = f"{name}_silver"
    folder = f"/Workspace/Users/{me}/.credit_lakehouse_sandbox"
    resources = resolved_bundle()

    for schema in (name, silver):
        _ensure_schema(w, schema)
    wheel = _upload_code(w, folder)
    bronze_existed = any(True for _ in w.tables.list(CATALOG, name))
    pipeline_id = _upsert_pipeline(
        w, f"sandbox-credit-lakehouse-{tag}", folder, name, silver,
        resources["pipelines"]["pipeline_silver"],
    )  # fmt: skip
    job_id = _upsert_job(
        w,
        job_settings(
            resources["jobs"]["diario"], f"sandbox-credit-lakehouse-{tag}", pipeline_id, wheel
        ),
    )

    _truncate_lakebase(name)
    for folder_path in (landing_path, autoloader_path):
        delete_folder(w, folder_path)
    _truncate_delta(w, name)
    _truncate_delta(w, silver)  # only the Gold tables of the gold_incremental task
    # The pipeline's dim_cliente calls the mask and filter functions: they must exist
    # before the full refresh (in the job, the governanca task creates them first).
    setup_governance(w, name, silver)
    if bronze_existed:
        _full_refresh(w, pipeline_id)  # empties every pipeline table, on the new code
    return Sandbox(name, silver, job_id, pipeline_id)


GOLD_TABLES = (
    "fct_carteira_mensal",
    "carteira_por_safra",
    "inadimplencia_over90",
    "provisao_perda_esperada",
    "reconciliacao",
    "cliente_resumo",
)


def gold_fingerprint(run_sql, schema: str) -> dict[str, list]:
    """Per Gold table: row count and an order-independent hash of every row.

    ``_processado_em`` is left out (it records when, not what). Two runs that wrote the
    same rows give the same fingerprint; a duplicated or changed row changes it.
    """
    from credit_lakehouse.gold import schemas as G  # noqa: N812

    specs = {s.name: s for s in G.TASK_TABLES}
    out = {}
    for table in GOLD_TABLES:
        columns = ", ".join(
            f"`{c.name}`" for c in specs[table].columns if c.name != "_processado_em"
        )
        out[table] = run_sql(
            f"SELECT count(*), sum(CAST(xxhash64({columns}) AS DECIMAL(38,0))) "
            f"FROM {CATALOG}.{schema}.{table}"
        )[0]
    return out
