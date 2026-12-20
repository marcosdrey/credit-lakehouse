"""Stage 0 "done when": a PR with green CI deploys to dev, and the same seed
generates the same numbers.

Runs against the real dev workspace, so it needs a Databricks profile:

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_0.py \
        -m acceptance -s
"""

from __future__ import annotations

import json
import subprocess
import uuid

import pytest

from generator import lakebase
from tests.acceptance.conftest import DATABASE, ENDPOINT, SEED

pytestmark = pytest.mark.acceptance

DAYS = "5"
REPO = "marcosdrey/credit-lakehouse"
GENERATOR_TASKS = ["ddl", "simular"]


@pytest.fixture(scope="module")
def two_runs(workspace):
    """Run the generator tasks of the deployed job twice, same seed, two disposable schemas."""
    from tests.acceptance.conftest import Disposable, bundle_job_id

    job_id = bundle_job_id()
    tag = uuid.uuid4().hex[:6]
    # 5 days from January 1st close no month, so no volume is needed for files.
    envs = [Disposable(workspace, f"tmp_accept_{tag}_{x}", job_id, with_volume=False) for x in "ab"]
    results = {}
    try:
        for env in envs:
            env.create()
            env.run_job(only=GENERATOR_TASKS, days=DAYS)
            with lakebase.connect(ENDPOINT, DATABASE) as conn:
                results[env.name] = lakebase.fingerprint(conn, env.name)
        yield results
    finally:
        for env in envs:
            env.drop()


def test_same_seed_generates_same_numbers(two_runs):
    a, b = two_runs.values()
    print("\nrun A:", json.dumps(a, indent=1))
    print("run B:", json.dumps(b, indent=1))
    assert a["clientes"]["rows"] == 5000
    assert a["propostas"]["rows"] > 0
    assert a == b  # same counts and same SHA-256 for every table


def test_database_matches_in_memory_simulation(two_runs):
    """The rows in Postgres are exactly what the pure simulation produces."""

    from generator.simulate import SimConfig, dataset_fingerprint, simulate_days

    config = SimConfig(seed=int(SEED))
    memory = dataset_fingerprint(*simulate_days(config, config.start_date, int(DAYS)))
    db = next(iter(two_runs.values()))
    assert {t: db[t]["sha256"] for t in db} == {t: memory[t] for t in db}


def test_last_dev_deploy_came_from_cd_after_green_ci():
    def gh(*args: str) -> list[dict]:
        out = subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout
        return json.loads(out)

    cd = gh(
        "run", "list", "--repo", REPO, "--workflow", "cd.yml", "--branch", "main",
        "--limit", "1", "--json", "conclusion,headSha,url",
    )  # fmt: skip
    assert cd and cd[0]["conclusion"] == "success", cd
    print("\nCD run:", cd[0]["url"])

    prs = gh(
        "pr", "list", "--repo", REPO, "--state", "merged", "--limit", "1",
        "--json", "number,mergeCommit,headRefOid",
    )  # fmt: skip
    assert prs and prs[0]["mergeCommit"]["oid"] == cd[0]["headSha"], (prs, cd)

    ci = gh(
        "run", "list", "--repo", REPO, "--workflow", "ci.yml", "--commit",
        prs[0]["headRefOid"], "--json", "conclusion,url",
    )  # fmt: skip
    assert any(r["conclusion"] == "success" for r in ci), ci
    print(f"PR #{prs[0]['number']} CI:", [r["url"] for r in ci])
