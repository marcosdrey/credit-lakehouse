"""Data quality: every check of every contract (contracts/*.yml) on the published Gold.

The test is generic: the rules come from the YAML files, so a new rule in a contract is
checked here without new code. It runs against the Gold of the dev deployment of
whoever runs it (``bundle summary``); set ``GOLD_SCHEMA`` to check another schema.
The job runs the same checks in its ``testes_qualidade`` task.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/data_quality -m data_quality
"""

from __future__ import annotations

import os

import pytest

from credit_lakehouse.quality.contracts import checks_for, load_contracts

pytestmark = pytest.mark.data_quality

CATALOG = "credit_dev"
CHECKS = [check for contract in load_contracts() for check in checks_for(contract, "", "")]


@pytest.fixture(scope="module")
def gold(workspace):
    if os.environ.get("GOLD_SCHEMA"):
        return os.environ["GOLD_SCHEMA"]
    from tests.acceptance.conftest import bundle_resources

    return bundle_resources()["schemas"]["gold"]["name"]


@pytest.mark.parametrize("check", CHECKS, ids=lambda c: f"{c.contrato}.{c.nome}")
def test_contract_check(workspace, gold, check):
    from tests.acceptance.conftest import run_sql

    (contract,) = [c for c in load_contracts() if c.produto == check.contrato]
    (sql,) = [c.sql for c in checks_for(contract, CATALOG, gold) if c.nome == check.nome]
    violations = int(run_sql(workspace, sql)[0][0])
    assert violations == 0, f"{check.contrato}.{check.nome}: {violations} violations\n{sql}"
