"""The app's routes with a fake data source (no Lakebase)."""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "app"))

from consultas import cliente_id_valido  # noqa: E402

from app import create_app, percentual, reais  # noqa: E402

INDICADORES = {
    "mes_referencia": "2024-03",
    "clientes_com_saldo": 2,
    "qtd_contratos": 3,
    "saldo_devedor": Decimal("1234567.80"),
    "saldo_over90": Decimal("100.00"),
    "pct_over90": Decimal("1.2345"),
    "provisao_estimada": Decimal("99.10"),
}
CLIENTE = {
    "cliente_id": 7, "nome": "Ana <b>", "cpf_cnpj_mascarado": "*********12", "tipo_pessoa": "PF",
    "segmento": "Varejo", "agencia": "0001", "mes_referencia": "2024-03", "qtd_contratos": 1,
    "qtd_contratos_over90": 0, "saldo_devedor": Decimal("10.50"), "saldo_vencido": Decimal("0"),
    "saldo_over90": Decimal("0"), "dias_atraso": 0, "estagio_risco": 1,
    "perda_esperada": Decimal("0.09"),
}  # fmt: skip


class Fonte:
    def indicadores(self):
        return INDICADORES

    def cliente(self, cliente_id):
        return CLIENTE if cliente_id == 7 else None


class ForaDoAr(Fonte):
    def indicadores(self):
        raise ConnectionError("endpoint asleep")


@pytest.fixture
def web():
    return create_app(Fonte()).test_client()


def test_page_shows_indicators_and_the_customer_escaped(web):
    html = web.get("/?cliente_id=7").get_data(as_text=True)
    assert "R$ 1.234.567,80" in html and "1,23%" in html and "2024-03" in html
    assert "*********12" in html and "Ana &lt;b&gt;" in html


@pytest.mark.parametrize("texto", ["abc", "-1", "1;drop", "0", "99999999999", "²"])
def test_invalid_ids_never_reach_the_database(web, texto):
    assert cliente_id_valido(texto) is None
    assert "ID de cliente válido" in web.get("/", query_string={"cliente_id": texto}).get_data(
        as_text=True
    )


def test_api(web):
    assert web.get("/api/indicadores").json["saldo_devedor"] == "1234567.80"
    assert web.get("/api/clientes/7").json["perda_esperada"] == "0.09"
    assert web.get("/api/clientes/8").status_code == 404
    assert web.get("/api/clientes/x").status_code == 400
    assert web.get("/nada").status_code == 404
    assert web.get("/health").json == {"status": "ok"}


def test_database_down_is_a_503_without_internal_details():
    web = create_app(ForaDoAr()).test_client()
    for rota in ("/", "/api/indicadores"):
        resposta = web.get(rota)
        assert resposta.status_code == 503
        assert "asleep" not in resposta.get_data(as_text=True)


def test_formats():
    assert reais(None) == "R$ 0,00"
    assert percentual(Decimal("12.5")) == "12,50%"
