from dataclasses import replace
from datetime import date, timedelta

from generator.simulate import (
    SimConfig,
    add_months,
    dataset_fingerprint,
    final_tables,
    simulate_days,
    state_from_tables,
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


def test_rebuilding_the_state_from_the_tables_changes_nothing():
    """A run that stops and restarts from the database gives the same result as one
    long run. This is what lets the job simulate one day per execution."""
    days = 70
    one_go = dataset_fingerprint(*simulate_days(SMALL, SMALL.start_date, days))

    customers, first = simulate_days(SMALL, SMALL.start_date, 40)
    tables = final_tables(customers, first)
    state = state_from_tables(SMALL, tables)  # what lakebase.load_state does
    _, second = simulate_days(SMALL, SMALL.start_date + timedelta(days=40), days - 40, state)
    restarted = dataset_fingerprint(customers, first + second)
    assert restarted == one_go


def test_known_numbers_for_seed_42():
    """Pins the output so that an accidental change in the rules is noticed."""
    customers, batches = simulate_days(SMALL, SMALL.start_date, 40)
    tables = final_tables(customers, batches)
    assert len(customers) == 300
    counts = tuple(len(tables[t]) for t in ("propostas", "contratos", "parcelas", "pagamentos"))
    assert counts == EXPECTED_COUNTS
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
            if c.status != "ATIVO" or c.contrato_origem_id:
                continue
            rows = [p for p in batch.parcelas if p.contrato_id == c.contrato_id]
            assert len(rows) == c.prazo_meses
            assert rows[0].data_vencimento == add_months(c.data_origem, 1)
            assert rows[-1].saldo_devedor == 0


def test_add_months_clamps_to_month_end():
    assert add_months(date(2024, 1, 31), 1) == date(2024, 2, 29)
    assert add_months(date(2024, 12, 15), 1) == date(2025, 1, 15)


EXPECTED_COUNTS = (674, 354, 14276, 100)
EXPECTED_PARCELAS_PREFIX = "a7a7a14f44fa8c33"
