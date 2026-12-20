from decimal import Decimal

import pytest

from generator.rules import price_installment, price_schedule


@pytest.mark.parametrize(
    ("principal", "rate", "term", "expected"),
    [
        # 10000 * 0.02 / (1 - 1.02^-12) = 200 / 0.2115066 = 945.596 -> 945.60
        ("10000", "0.02", 12, "945.60"),
        # 1000 * 0.01 / (1 - 1.01^-3) = 10 / 0.0294099 = 340.022 -> 340.02
        ("1000", "0.01", 3, "340.02"),
        # zero rate: straight division
        ("1200", "0", 12, "100.00"),
        # one installment: principal plus one month of interest
        ("500", "0.05", 1, "525.00"),
    ],
)
def test_price_installment_matches_hand_calculation(principal, rate, term, expected):
    assert price_installment(Decimal(principal), Decimal(rate), term) == Decimal(expected)


def test_schedule_pays_off_the_principal():
    rows = price_schedule(Decimal("10000"), Decimal("0.02"), 12)
    assert len(rows) == 12
    assert rows[-1].balance_after == Decimal("0.00")
    assert sum(r.amortization for r in rows) == Decimal("10000.00")
    # all but the last installment equal the PMT
    assert {r.installment for r in rows[:-1]} == {Decimal("945.60")}


def test_schedule_first_row_by_hand():
    first = price_schedule(Decimal("10000"), Decimal("0.02"), 12)[0]
    assert first.interest == Decimal("200.00")  # 10000 * 2%
    assert first.amortization == Decimal("745.60")  # 945.60 - 200.00
    assert first.balance_after == Decimal("9254.40")


def test_invalid_term():
    with pytest.raises(ValueError):
        price_installment(Decimal("1000"), Decimal("0.01"), 0)
