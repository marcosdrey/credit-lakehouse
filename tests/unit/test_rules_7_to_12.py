"""Rules 7 to 12 of the generator (stage 1)."""

import csv
import io
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal

from generator import dirt, rules
from generator.documents import is_valid_cnpj, is_valid_cpf
from generator.monthly_files import bureau_path, scr_path
from generator.simulate import (
    SimConfig,
    final_tables,
    generate_customers,
    initial_state,
    plan_payments,
    simulate_days,
)

SMALL = SimConfig(seed=42, n_customers=300)


def _run(days: int, config: SimConfig = SMALL):
    customers, batches = simulate_days(config, config.start_date, days)
    return customers, batches, final_tables(customers, batches)


# --- Rule 7 ----------------------------------------------------------------------


def test_payroll_loan_is_almost_never_late():
    assert rules.late_probability("CONSIGNADO", 300) < 0.02
    assert rules.late_probability("CREDITO_PESSOAL", 700) > rules.late_probability(
        "CONSIGNADO", 700
    )


def test_late_probability_grows_as_score_drops():
    for product in rules.LATE_BASE:
        assert rules.late_probability(product, 400) > rules.late_probability(product, 850)


def test_delinquency_bands():
    assert [rules.delinquency_band(d) for d in (0, 1, 30, 31, 60, 61, 90, 91)] == [
        "EM_DIA", "1-30", "1-30", "31-60", "31-60", "61-90", "61-90", "90+",
    ]  # fmt: skip


def test_payment_plan_is_ordered_and_default_is_final():
    dues = [date(2024, 2, 10) + timedelta(days=30 * i) for i in range(48)]
    for k in range(200):
        plan = plan_payments(42, f"C-test-{k}", "CREDITO_PESSOAL", 350, dues)
        pays = [p.pay_date for p in plan]
        if None in pays:  # after a default nothing else is paid
            first = pays.index(None)
            assert all(p is None for p in pays[first:])
        paid = [p for p in pays if p is not None]
        assert paid == sorted(paid)
        assert all(p.posted_on >= p.pay_date for p in plan if p.pay_date)


def test_payment_plan_is_deterministic():
    dues = [date(2024, 2, 10) + timedelta(days=30 * i) for i in range(12)]
    a = plan_payments(42, "C1", "VEICULO", 600, dues)
    b = plan_payments(42, "C1", "VEICULO", 600, dues)
    assert a == b


def test_late_customers_pay_again():
    """Some installments are paid after the due date (the customer comes back)."""
    _, _, tables = _run(120)
    late_paid = [
        p for p in tables["parcelas"]
        if p["status"] == "PAGA" and p["data_pagamento"] > p["data_vencimento"]
    ]  # fmt: skip
    assert late_paid


def test_every_payment_of_an_existing_contract_matches_a_paid_installment():
    _, _, tables = _run(90)
    paid = {(p["contrato_id"], p["numero_parcela"]): p for p in tables["parcelas"]}
    for pg in tables["pagamentos"]:
        if pg["pagamento_id"].startswith("PG-ORFAO"):
            continue
        parcela = paid[(pg["contrato_id"], pg["numero_parcela"])]
        assert parcela["status"] in ("PAGA", "RENEGOCIADA")
        assert pg["valor_pago"] == parcela["valor_parcela"]


# --- Rule 8 ----------------------------------------------------------------------


def test_renegotiation_points_to_the_original_and_is_longer():
    _, _, tables = _run(150)
    contracts = {c["contrato_id"]: c for c in tables["contratos"]}
    renegotiated = [c for c in contracts.values() if c["contrato_origem_id"]]
    assert renegotiated, "150 days must produce at least one renegotiation"
    for new in renegotiated:
        old = contracts[new["contrato_origem_id"]]
        assert old["status"] == "RENEGOCIADO"
        assert new["cliente_id"] == old["cliente_id"]
        assert new["data_origem"] > old["data_origem"]
        unpaid = [
            p for p in tables["parcelas"]
            if p["contrato_id"] == old["contrato_id"] and p["status"] == "RENEGOCIADA"
        ]  # fmt: skip
        assert new["prazo_meses"] > len(unpaid)
        assert new["proposta_id"].startswith("R")


def test_renegotiated_term_is_capped():
    assert rules.renegotiated_term(10) == 22
    assert rules.renegotiated_term(200) == rules.RENEGOTIATION_MAX_TERM


# --- Rule 9 ----------------------------------------------------------------------


def test_risk_stage_bands():
    assert [rules.risk_stage(d) for d in (0, 30, 31, 90, 91, 400)] == [1, 1, 2, 2, 3, 3]


# --- Rule 10 ---------------------------------------------------------------------


def test_about_two_percent_of_customers_change_per_month():
    config = SimConfig(seed=42, n_customers=2000, proposals_per_day=0.5)  # fast: few contracts
    _, batches = simulate_days(config, config.start_date, 365)
    changes = sum(len(b.clientes) for b in batches)
    monthly_share = changes / 12 / config.n_customers
    assert 0.015 < monthly_share < 0.025


def test_registration_change_keeps_segment_consistent():
    _, batches = simulate_days(SMALL, SMALL.start_date, 120)
    changed = [c for b in batches for c in b.clientes]
    assert changed
    for c in changed:
        assert c.segmento == rules.segment_for(c.tipo_pessoa, c.renda_mensal)


# --- Rule 11 ---------------------------------------------------------------------


def test_more_proposals_in_december_than_in_january():
    config = SimConfig(seed=42, n_customers=300, start_date=date(2024, 1, 1))
    _, batches = simulate_days(config, config.start_date, 366)
    by_month = Counter()
    for b in batches:
        by_month[b.day.month] += sum(1 for p in b.propostas if p.proposta_id.startswith("P"))
    assert by_month[12] > by_month[6] > by_month[1]


# --- Rule 12 ---------------------------------------------------------------------


def test_documents_with_and_without_mask():
    customers = generate_customers(SimConfig(seed=42, n_customers=1000))
    masked = [c for c in customers if not c.cpf_cnpj.isdigit()]
    share = len(masked) / len(customers)
    assert 0.25 < share < 0.35
    for c in customers:  # dirt changes the format, never the check digits
        assert is_valid_cpf(c.cpf_cnpj) if c.tipo_pessoa == "PF" else is_valid_cnpj(c.cpf_cnpj)


def test_dirt_is_deterministic():
    a = generate_customers(SimConfig(seed=42, n_customers=200))
    b = generate_customers(SimConfig(seed=42, n_customers=200))
    assert [c.cpf_cnpj for c in a] == [c.cpf_cnpj for c in b]


def test_some_payments_are_posted_after_the_month_close():
    _, _, tables = _run(120)
    late_posted = [
        p for p in tables["pagamentos"]
        if (p["created_at"].year, p["created_at"].month)
        != (p["data_pagamento"].year, p["data_pagamento"].month)
    ]  # fmt: skip
    assert late_posted


def test_late_posting_lag_only_at_month_end():
    assert dirt.late_posting_lag(42, "x", date(2024, 3, 10)) == 0
    lags = [dirt.late_posting_lag(42, f"k{i}", date(2024, 3, 30)) for i in range(400)]
    assert any(lags)
    for lag in lags:  # a delayed posting always lands in the next month
        assert lag == 0 or (date(2024, 3, 30) + timedelta(days=lag)).month == 4


def test_orphan_payments_point_to_contracts_that_do_not_exist():
    _, _, tables = _run(90)
    contract_ids = {c["contrato_id"] for c in tables["contratos"]}
    orphans = [p for p in tables["pagamentos"] if p["contrato_id"] not in contract_ids]
    assert orphans
    assert all(p["pagamento_id"].startswith("PG-ORFAO") for p in orphans)


def _read_csv(text: str) -> list[dict]:
    return list(csv.DictReader(io.StringIO(text)))


def test_monthly_files_on_month_end_only():
    _, batches, _ = _run(62)
    with_files = [b.day for b in batches if b.arquivos]
    assert with_files == [date(2024, 1, 31), date(2024, 2, 29)]
    jan = next(b for b in batches if b.day == date(2024, 1, 31))
    assert set(jan.arquivos) == {bureau_path(jan.day), scr_path(jan.day)}


def test_bureau_dates_in_two_formats_some_broken_and_duplicates():
    config = SimConfig(seed=42, n_customers=3000)
    _, batches = simulate_days(config, config.start_date, 31)
    rows = _read_csv(batches[-1].arquivos[bureau_path(date(2024, 1, 31))])
    dates = Counter(r["data_referencia"] for r in rows)
    assert dates["2024-01-31"] > dates["31/01/2024"] > dates["2024-01-32"] > 0
    ids = Counter(r["cliente_id"] for r in rows)
    duplicated = [k for k, n in ids.items() if n > 1]
    assert 0 < len(duplicated) < 0.03 * config.n_customers
    assert len(ids) == config.n_customers  # one row per customer, plus duplicates


def test_scr_gains_a_new_column_from_march():
    _, batches, _ = _run(92)
    files = {b.day: b.arquivos for b in batches if b.arquivos}
    feb = _read_csv(files[date(2024, 2, 29)][scr_path(date(2024, 2, 29))])
    mar = _read_csv(files[date(2024, 3, 31)][scr_path(date(2024, 3, 31))])
    assert dirt.SCR_NEW_COLUMN not in feb[0]
    assert dirt.SCR_NEW_COLUMN in mar[0]


def test_scr_difference_is_explained_by_late_posted_payments():
    """SCR balance = unpaid principal in the core minus the payments already made but
    not yet posted (rule 12). Stage 3 reconciliation relies on exactly this."""
    state = initial_state(SMALL)
    customers = list(state.customers.values())
    _, batches = simulate_days(SMALL, SMALL.start_date, 31, state)
    tables = final_tables(customers, batches)
    month_end = date(2024, 1, 31)
    scr = _read_csv(batches[-1].arquivos[scr_path(month_end)])
    unique = {r["cliente_id"]: r for r in scr}  # drop the deliberate duplicates (rule 12)
    scr_total = sum(Decimal(r["carteira_instituicao"]) for r in unique.values())

    core_unpaid = sum(
        p["valor_amortizacao"] for p in tables["parcelas"] if p["status"] in ("ABERTA", "ATRASADA")
    )
    paid_not_posted = sum(
        parcela.valor_amortizacao
        for cs in state.contracts.values()
        for parcela, plan in zip(cs.parcelas, cs.plano, strict=True)
        if parcela.status in ("ABERTA", "ATRASADA")
        and plan.pay_date is not None
        and plan.pay_date <= month_end < plan.posted_on
    )
    assert paid_not_posted > 0
    assert scr_total == core_unpaid - paid_not_posted
