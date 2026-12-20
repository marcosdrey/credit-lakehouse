import random
from decimal import Decimal

from generator import rules
from generator.rules import PRODUCTS, REFUSAL_INCOME, REFUSAL_SCORE, approval_decision


def test_approval_at_exactly_30_percent_is_approved():
    product = PRODUCTS["CREDITO_PESSOAL"]
    assert approval_decision(Decimal("300.00"), Decimal("1000.00"), 700, product) is None


def test_approval_above_30_percent_is_refused():
    product = PRODUCTS["CREDITO_PESSOAL"]
    assert approval_decision(Decimal("300.01"), Decimal("1000.00"), 700, product) == REFUSAL_INCOME


def test_score_equal_to_minimum_is_approved():
    product = PRODUCTS["VEICULO"]
    assert approval_decision(Decimal("100"), Decimal("5000"), product.min_score, product) is None


def test_score_below_minimum_is_refused_even_with_low_commitment():
    product = PRODUCTS["VEICULO"]
    decision = approval_decision(Decimal("100"), Decimal("5000"), product.min_score - 1, product)
    assert decision == REFUSAL_SCORE


def test_score_grows_with_income_and_drops_with_delinquency():
    low = rules.bureau_score(Decimal("1500"), "PF")
    high = rules.bureau_score(Decimal("20000"), "PF")
    late = rules.bureau_score(Decimal("20000"), "PF", max_days_late=60)
    assert low == 450
    assert high > low
    assert late < high


def test_score_is_clipped():
    assert rules.bureau_score(Decimal("10"), "PF", max_days_late=500) == 300
    assert rules.bureau_score(Decimal("10000000"), "PF") == 900


def test_rate_spread_grows_as_score_drops():
    product = PRODUCTS["CREDITO_PESSOAL"]
    assert rules.monthly_rate(product, 900) == product.base_rate
    assert rules.monthly_rate(product, 300) == product.base_rate + product.max_spread
    assert rules.monthly_rate(product, 500) > rules.monthly_rate(product, 800)


def test_segment_from_income():
    assert rules.segment_for("PF", Decimal("9999.99")) == "Varejo"
    assert rules.segment_for("PF", Decimal("10000")) == "Prime"
    assert rules.segment_for("PJ", Decimal("5000")) == "Empresas"


def test_products_by_person_type():
    rng = random.Random(3)
    pf = {rules.draw_product(rng, "PF").code for _ in range(300)}
    pj = {rules.draw_product(rng, "PJ").code for _ in range(50)}
    assert pf == {"CREDITO_PESSOAL", "CONSIGNADO", "VEICULO"}
    assert pj == {"CAPITAL_GIRO"}


def test_income_is_skewed():
    rng = random.Random(4)
    incomes = sorted(float(rules.draw_monthly_income(rng, "PF")) for _ in range(5000))
    median = incomes[len(incomes) // 2]
    mean = sum(incomes) / len(incomes)
    assert mean > median  # right-skewed: a few high incomes pull the mean up
    assert min(incomes) >= rules.PF_INCOME_FLOOR
