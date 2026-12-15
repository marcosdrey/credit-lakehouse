from dataclasses import replace
from datetime import date, timedelta

from generator.simulate import (
    SimConfig,
    add_months,
    dataset_fingerprint,
    generate_customers,
    simulate_day,
    simulate_days,
)

SMALL = SimConfig(seed=42, n_customers=300)


def test_same_seed_same_numbers():
    first = dataset_fingerprint(*simulate_days(SMALL, SMALL.start_date, 10))
    second = dataset_fingerprint(*simulate_days(SMALL, SMALL.start_date, 10))
    assert first == second


def test_different_seed_different_numbers():
    a = dataset_fingerprint(*simulate_days(SMALL, SMALL.start_date, 5))
    b = dataset_fingerprint(*simulate_days(replace(SMALL, seed=7), SMALL.start_date, 5))
    assert a["clientes"] != b["clientes"]
    assert a["propostas"] != b["propostas"]


def test_day_does_not_depend_on_call_order():
    customers = {c.cliente_id: c for c in generate_customers(SMALL)}
    day5 = SMALL.start_date + timedelta(days=5)
    alone = simulate_day(SMALL, day5, customers)
    for i in range(5):  # simulate other days first
        simulate_day(SMALL, SMALL.start_date + timedelta(days=i), customers)
    again = simulate_day(SMALL, day5, customers)
    assert alone == again


def test_known_numbers_for_seed_42():
    """Pins the output so that an accidental change in the rules is noticed."""
    customers, batches = simulate_days(SMALL, SMALL.start_date, 10)
    props = [p for b in batches for p in b.propostas]
    contracts = [c for b in batches for c in b.contratos]
    installments = [p for b in batches for p in b.parcelas]
    assert len(customers) == 300
    assert (len(props), len(contracts), len(installments)) == EXPECTED_COUNTS
    assert dataset_fingerprint(customers, batches)["parcelas"].startswith(EXPECTED_PARCELAS_PREFIX)


def test_ids_are_unique_and_contracts_match_approved_proposals():
    _, batches = simulate_days(SMALL, SMALL.start_date, 20)
    props = [p for b in batches for p in b.propostas]
    contracts = [c for b in batches for c in b.contratos]
    assert len({p.proposta_id for p in props}) == len(props)
    approved = {p.proposta_id for p in props if p.status == "APROVADA"}
    assert {c.proposta_id for c in contracts} == approved
    refused = [p for p in props if p.status == "RECUSADA"]
    assert refused, "some proposals must be refused"
    assert all(p.motivo_recusa for p in refused)


def test_installments_follow_the_contract():
    _, batches = simulate_days(SMALL, SMALL.start_date, 5)
    for batch in batches:
        for c in batch.contratos:
            rows = [p for p in batch.parcelas if p.contrato_id == c.contrato_id]
            assert len(rows) == c.prazo_meses
            assert rows[0].data_vencimento == add_months(c.data_origem, 1)
            assert rows[-1].saldo_devedor == 0


def test_add_months_clamps_to_month_end():
    assert add_months(date(2024, 1, 31), 1) == date(2024, 2, 29)
    assert add_months(date(2024, 12, 15), 1) == date(2025, 1, 15)


EXPECTED_COUNTS = (214, 114, 4944)
EXPECTED_PARCELAS_PREFIX = "7edd3b91cd58d38c"
