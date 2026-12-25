"""Stage 5 "done when": dashboard, app and Gold show the same numbers.

For the last closed month of the deployed dev bundle, the same five numbers come from:

1. the Gold tables, with the formulas written here by hand (the independent source);
2. the metric view, the only dataset of the dashboard;
3. the synced table in Lakebase, the only source of the app;
4. the running app, through its HTTP API.

Counts and balances must be identical. ``pct_over90`` is compared with 4 decimals and
the provision in cents. The product ``provisao_perda_esperada`` rounds each group to
cents before adding, so against it the tolerance is half a cent per group.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_5.py \
        -m acceptance -s
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from decimal import Decimal

import pytest

from tests.acceptance.conftest import CATALOG, DATABASE, ENDPOINT, bundle_resources, run_sql

pytestmark = pytest.mark.acceptance

NAMES = ("qtd_contratos", "saldo_devedor", "saldo_over90", "pct_over90", "provisao_estimada")
SCALE = {"qtd_contratos": 0, "pct_over90": 4}


def numbers(values) -> dict[str, Decimal]:
    return {n: round(Decimal(str(v)), SCALE.get(n, 2)) for n, v in zip(NAMES, values, strict=True)}


@pytest.fixture(scope="module")
def deployed(workspace):
    resources = bundle_resources()
    gold = f"{CATALOG}.{resources['schemas']['gold']['name']}"
    month = run_sql(workspace, f"SELECT max(mes_referencia) FROM {gold}.fct_carteira_mensal")[0][0]
    if month is None:
        pytest.skip("no closed month yet: run the dev job for more days first")
    return {
        "w": workspace,
        "gold": gold,
        "schema": resources["schemas"]["gold"]["name"],
        "month": month,
        "app": resources["apps"]["consulta"]["name"],
    }


@pytest.fixture(scope="module")
def expected(deployed):
    g = deployed["gold"]
    row = run_sql(
        deployed["w"],
        f"SELECT count(*), sum(f.saldo_devedor), sum(if(f.dias_atraso > 90, f.saldo_devedor, 0)), "
        "100 * sum(if(f.dias_atraso > 90, f.saldo_devedor, 0)) / sum(f.saldo_devedor), "
        f"sum(f.saldo_devedor * p.pd * p.lgd) FROM {g}.fct_carteira_mensal f "
        f"JOIN {g}.parametros_risco p USING (faixa_atraso) "
        f"WHERE f.mes_referencia = '{deployed['month']}'",
    )[0]
    result = numbers(row)
    print(f"\n{deployed['month']} gold        {result}")
    return result


def measures(where: str, deployed) -> dict[str, Decimal]:
    listed = ", ".join(f"MEASURE({n})" for n in NAMES)
    sql = f"SELECT {listed} FROM {deployed['gold']}.carteira_credito {where}"
    return numbers(run_sql(deployed["w"], sql)[0])


def test_metric_view_equals_gold(deployed, expected):
    found = measures(f"WHERE mes_referencia = '{deployed['month']}'", deployed)
    print(f"\n{deployed['month']} metric view {found}")
    assert found == expected


def test_a_query_without_month_uses_the_last_one_instead_of_adding(deployed, expected):
    assert measures("", deployed) == expected


def test_provision_product_differs_only_by_its_rounding(deployed, expected):
    total, groups = run_sql(
        deployed["w"],
        f"SELECT sum(perda_esperada), count(*) FROM {deployed['gold']}.provisao_perda_esperada "
        f"WHERE mes_referencia = '{deployed['month']}'",
    )[0]
    tolerance = Decimal("0.005") * (int(groups) + 1)
    assert abs(Decimal(total) - expected["provisao_estimada"]) <= tolerance


def test_synced_table_equals_gold(deployed, expected):
    from psycopg import sql

    from generator import lakebase

    with lakebase.connect(ENDPOINT, DATABASE) as conn:
        row = conn.execute(
            sql.SQL(
                "SELECT max(mes_referencia), sum(qtd_contratos), sum(saldo_devedor), "
                "sum(saldo_over90), 100 * sum(saldo_over90) / sum(saldo_devedor), "
                "sum(perda_esperada) FROM {}"
            ).format(sql.Identifier(deployed["schema"], "cliente_resumo"))
        ).fetchone()
    found = numbers(row[1:])
    print(f"\n{row[0]} lakebase    {found}")
    assert row[0] == deployed["month"] and found == expected


def app_json(w, url: str) -> dict:
    """GET with the caller's own token; retries while Lakebase wakes up."""
    request = urllib.request.Request(url, headers=w.config.authenticate())
    for attempt in range(4):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if error.code != 503 or attempt == 3:
                raise
            time.sleep(10)
    raise AssertionError("unreachable")


def test_app_answers_with_the_same_numbers(deployed, expected):
    app = deployed["w"].apps.get(deployed["app"])
    data = app_json(deployed["w"], f"{app.url}/api/indicadores")
    found = numbers([data[n] for n in NAMES])
    print(f"\n{data['mes_referencia']} app         {found}")
    assert data["mes_referencia"] == deployed["month"] and found == expected
    customer = app_json(deployed["w"], f"{app.url}/api/clientes/1")
    assert customer["cliente_id"] == 1
    assert set(customer["cpf_cnpj_mascarado"][:-2]) == {"*"}
