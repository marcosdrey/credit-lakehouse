"""Monthly files left in the landing volume when a simulated month closes.

- ``bureau_mensal``: one row per customer with the credit bureau view (score, restriction).
- ``scr_mercado_mensal``: one row per customer with what the market registry (SCR, the
  Central Bank credit registry, here fictional) knows: this institution's portfolio and
  the rest of the market.

Both files use the *real* payment dates (``PlannedPayment.pay_date``), even for
payments that reach the core late (rule 12). That is what makes the stage 3
reconciliation find differences explained by a known rule.
"""

from __future__ import annotations

import csv
import io
import math
from datetime import date
from decimal import Decimal

from generator import dirt, rules
from generator.rng import make_rng, poisson
from generator.simulate import OPEN, SimConfig, SimState

BUREAU_COLUMNS = (
    "cliente_id", "cpf_cnpj", "data_referencia", "score", "qtd_consultas_90d", "possui_restricao",
)  # fmt: skip
SCR_COLUMNS = (
    "cliente_id", "cpf_cnpj", "mes_referencia", "carteira_instituicao", "vencido_instituicao",
    "dias_atraso_max", "carteira_outras_instituicoes", "qtd_instituicoes",
)  # fmt: skip


def bureau_path(month_end: date) -> str:
    return f"bureau_mensal/bureau_mensal_{month_end:%Y-%m}.csv"


def scr_path(month_end: date) -> str:
    return f"scr_mercado_mensal/scr_mercado_mensal_{month_end:%Y-%m}.csv"


def portfolio_by_customer(state: SimState, month_end: date) -> dict[int, dict]:
    """Balance, overdue amount and worst days late of each customer at the month end.

    Balance = sum of the principal (amortization) of every installment not really paid
    yet. Overdue = the part of it whose due date has passed.
    """
    out: dict[int, dict] = {}
    for cs in state.contracts.values():
        agg = out.setdefault(
            cs.contrato.cliente_id,
            {"saldo": Decimal(0), "vencido": Decimal(0), "dias_atraso": 0},
        )
        for parcela, plan in zip(cs.parcelas, cs.plano, strict=True):
            if parcela.status not in OPEN:
                continue
            if plan.pay_date is not None and plan.pay_date <= month_end:
                continue  # really paid, even if the core has not seen it yet
            agg["saldo"] += parcela.valor_amortizacao
            if parcela.data_vencimento < month_end:
                agg["vencido"] += parcela.valor_amortizacao
                agg["dias_atraso"] = max(
                    agg["dias_atraso"], (month_end - parcela.data_vencimento).days
                )
    return out


def _digits(document: str) -> str:
    return "".join(ch for ch in document if ch.isdigit())


def bureau_rows(config: SimConfig, month_end: date, state: SimState) -> list[dict]:
    portfolio = portfolio_by_customer(state, month_end)
    rows = []
    for cliente_id in sorted(state.customers):
        c = state.customers[cliente_id]
        late = portfolio.get(cliente_id, {}).get("dias_atraso", 0)
        rng = make_rng(config.seed, "bureau", month_end, cliente_id)
        row = {
            "cliente_id": cliente_id,
            "cpf_cnpj": _digits(c.cpf_cnpj),
            "data_referencia": dirt.reference_date_text(config.seed, month_end, cliente_id),
            "score": rules.bureau_score(
                c.renda_mensal, c.tipo_pessoa, late, rules.draw_score_noise(rng)
            ),
            "qtd_consultas_90d": poisson(rng, 0.6),
            "possui_restricao": "S" if late > 90 else "N",
        }
        rows.append(row)
        if dirt.is_duplicated(config.seed, "bureau", month_end, cliente_id):
            rows.append(dict(row))
    return rows


def scr_rows(config: SimConfig, month_end: date, state: SimState) -> list[dict]:
    portfolio = portfolio_by_customer(state, month_end)
    new_column = dirt.scr_has_new_column(month_end)
    rows = []
    for cliente_id in sorted(state.customers):
        c = state.customers[cliente_id]
        mine = portfolio.get(cliente_id, {"saldo": Decimal(0), "vencido": Decimal(0)})
        rng = make_rng(config.seed, "scr", month_end, cliente_id)
        n_others = poisson(rng, 1.2)
        others = Decimal(0)
        if n_others:
            multiple = rng.lognormvariate(math.log(3.0), 0.8) * n_others
            others = rules.money(float(c.renda_mensal) * multiple)
        row = {
            "cliente_id": cliente_id,
            "cpf_cnpj": _digits(c.cpf_cnpj),
            "mes_referencia": f"{month_end:%Y-%m}",
            "carteira_instituicao": rules.money(mine["saldo"]),
            "vencido_instituicao": rules.money(mine["vencido"]),
            "dias_atraso_max": portfolio.get(cliente_id, {}).get("dias_atraso", 0),
            "carteira_outras_instituicoes": others,
            "qtd_instituicoes": n_others + (1 if mine["saldo"] > 0 else 0),
        }
        if new_column:
            row[dirt.SCR_NEW_COLUMN] = rules.money(float(c.renda_mensal) * rng.uniform(1, 6))
        rows.append(row)
        if dirt.is_duplicated(config.seed, "scr", month_end, cliente_id):
            rows.append(dict(row))
    return rows


def to_csv(rows: list[dict], columns: tuple[str, ...]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buffer.getvalue()


def monthly_files(config: SimConfig, month_end: date, state: SimState) -> dict[str, str]:
    scr_columns = SCR_COLUMNS
    if dirt.scr_has_new_column(month_end):
        scr_columns = (*SCR_COLUMNS, dirt.SCR_NEW_COLUMN)
    return {
        bureau_path(month_end): to_csv(bureau_rows(config, month_end, state), BUREAU_COLUMNS),
        scr_path(month_end): to_csv(scr_rows(config, month_end, state), scr_columns),
    }
