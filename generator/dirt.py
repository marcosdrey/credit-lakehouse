"""Rule 12: deliberate dirt, so that the Silver layer has real problems to solve.

Every decision is drawn from its own keyed random stream (see ``rng.py``), so the
same seed always dirties the same rows and the tests know what to expect.

| Dirt                                   | Where                | Silver treatment              |
|----------------------------------------|----------------------|-------------------------------|
| CPF/CNPJ with and without mask         | clientes             | standardize, validate digits  |
| Date in two formats (and a few broken) | bureau_mensal        | parse both, quarantine rest   |
| Duplicated line                        | monthly files        | dedupe by natural key         |
| Payment posted after the month close   | pagamentos           | reprocess the month with MERGE|
| Payment without contract               | pagamentos           | quarantine and alert          |
| New column in the file                 | scr_mercado_mensal   | Auto Loader schema evolution  |
"""

from __future__ import annotations

import calendar
from datetime import date, timedelta
from decimal import Decimal

from generator.documents import format_cnpj, format_cpf
from generator.rng import make_rng

MASKED_DOCUMENT_SHARE = 0.30

LATE_POSTING_WINDOW_DAYS = 3  # payments made in the last days of the month...
LATE_POSTING_PROBABILITY = 0.25  # ...may reach the core only next month
LATE_POSTING_MAX_EXTRA_DAYS = 5

ORPHAN_PAYMENT_PROBABILITY = 0.15  # chance per simulated day

BR_DATE_SHARE = 0.30
BROKEN_DATE_SHARE = 0.005
DUPLICATE_ROW_SHARE = 0.01

# From this month on, scr_mercado_mensal carries one extra column.
SCR_NEW_COLUMN = "limite_credito_mercado"
SCR_NEW_COLUMN_FROM = date(2024, 3, 1)


def stored_document(seed: int, cliente_id: int, document: str) -> str:
    """CPF/CNPJ as the core stores it: digits only for most, formatted for some."""
    rng = make_rng(seed, "sujeira_documento", key=cliente_id)
    if rng.random() >= MASKED_DOCUMENT_SHARE:
        return document
    return format_cpf(document) if len(document) == 11 else format_cnpj(document)


def late_posting_lag(seed: int, key: str, pay_date: date) -> int:
    """Days between the real payment and its arrival in the core (usually 0).

    A payment made in the last ``LATE_POSTING_WINDOW_DAYS`` of a month may be posted
    in the next month, after the month was closed.
    """
    last_day = calendar.monthrange(pay_date.year, pay_date.month)[1]
    days_to_end = last_day - pay_date.day
    if days_to_end >= LATE_POSTING_WINDOW_DAYS:
        return 0
    rng = make_rng(seed, "sujeira_pagamento_atrasado", key=key)
    if rng.random() >= LATE_POSTING_PROBABILITY:
        return 0
    return days_to_end + rng.randint(1, LATE_POSTING_MAX_EXTRA_DAYS)


def orphan_payment(seed: int, day: date) -> dict | None:
    """Maybe one payment for a contract that does not exist (ids before the simulation)."""
    rng = make_rng(seed, "sujeira_pagamento_orfao", day)
    if rng.random() >= ORPHAN_PAYMENT_PROBABILITY:
        return None
    fake_origin = day - timedelta(days=400 + rng.randint(0, 300))
    return {
        "pagamento_id": f"PG-ORFAO-{day:%Y%m%d}",
        "contrato_id": f"C{fake_origin:%Y%m%d}-9{rng.randint(0, 999):03d}",
        "numero_parcela": rng.randint(1, 24),
        "valor_pago": Decimal(str(round(rng.uniform(150, 2500), 2))).quantize(Decimal("0.01")),
    }


def reference_date_text(seed: int, month_end: date, cliente_id: int) -> str:
    """bureau_mensal reference date: ISO for most rows, dd/mm/yyyy for some, a few broken."""
    rng = make_rng(seed, "sujeira_data_bureau", month_end, cliente_id)
    u = rng.random()
    if u < BROKEN_DATE_SHARE:
        return f"{month_end.year}-{month_end.month:02d}-32"  # day 32: cannot be parsed
    if u < BROKEN_DATE_SHARE + BR_DATE_SHARE:
        return f"{month_end:%d/%m/%Y}"
    return month_end.isoformat()


def is_duplicated(seed: int, file: str, month_end: date, cliente_id: int) -> bool:
    rng = make_rng(seed, f"sujeira_duplicata_{file}", month_end, cliente_id)
    return rng.random() < DUPLICATE_ROW_SHARE


def scr_has_new_column(month_end: date) -> bool:
    return month_end >= SCR_NEW_COLUMN_FROM
