"""Business rules 1 to 11 of the fictional credit core (rule 12 lives in ``dirt.py``).

All rules are didactic and public. None of them comes from a real bank.

1. Profile: PF or PJ, skewed income, segment derived from income.
2. Bureau score: 300-900, grows with income, drops with the customer's own delinquency.
3. Products: personal loan, payroll loan and vehicle for PF; working capital for PJ.
4. Rate: product base rate plus a spread that grows as the score drops.
5. Approval: refused when the installment exceeds 30% of income or the score is
   below the product minimum. Refusals are recorded.
6. Installment: Price table (French amortization), PMT = PV * i / (1 - (1 + i)^-n).
7. Payment: the chance of paying late depends on score and product (payroll loans are
   almost never late); delinquency moves through bands and the customer may pay again.
8. Renegotiation: a contract 60+ days late may become a new, longer contract linked
   to the original one.
9. Risk stage (didactic, inspired by CMN Resolution 4,966): 1 up to 30 days late,
   2 from 31 to 90, 3 above 90.
10. Registration change: about 2% of customers change income, segment or branch per month.
11. Seasonality: more lending in December, less in January.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

CENT = Decimal("0.01")
RATE_Q = Decimal("0.000001")

SCORE_MIN = 300
SCORE_MAX = 900

MAX_INCOME_COMMITMENT = Decimal("0.30")


def money(value: Decimal | float | int) -> Decimal:
    """Round to cents, half up (the usual rule for currency)."""
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


# --- Rule 1: profile -------------------------------------------------------------

PF_SHARE = 0.90
PF_MEDIAN_INCOME = 3_000.0
PF_INCOME_SIGMA = 0.8
PF_INCOME_FLOOR = 1_500.0
PJ_MEDIAN_REVENUE = 80_000.0
PJ_REVENUE_SIGMA = 1.0
PJ_REVENUE_FLOOR = 10_000.0
PRIME_INCOME_THRESHOLD = Decimal("10000")


def draw_person_type(rng: random.Random) -> str:
    return "PF" if rng.random() < PF_SHARE else "PJ"


def draw_monthly_income(rng: random.Random, person_type: str) -> Decimal:
    """Lognormal income: many low incomes, a long tail of high ones."""
    if person_type == "PF":
        value = rng.lognormvariate(math.log(PF_MEDIAN_INCOME), PF_INCOME_SIGMA)
        return money(max(value, PF_INCOME_FLOOR))
    value = rng.lognormvariate(math.log(PJ_MEDIAN_REVENUE), PJ_REVENUE_SIGMA)
    return money(max(value, PJ_REVENUE_FLOOR))


def segment_for(person_type: str, monthly_income: Decimal) -> str:
    if person_type == "PJ":
        return "Empresas"
    return "Prime" if monthly_income >= PRIME_INCOME_THRESHOLD else "Varejo"


# --- Rule 2: bureau score --------------------------------------------------------

SCORE_ANCHOR_INCOME = 1_500.0
SCORE_AT_ANCHOR = 450.0
SCORE_PER_LOG_INCOME = 110.0
SCORE_NOISE_SD = 60.0
SCORE_PENALTY_PER_LATE_DAY = 4.0
SCORE_MAX_PENALTY = 250.0
PJ_INCOME_SCALE = 20.0  # PJ revenue is divided by this to compare with PF income


def bureau_score(
    monthly_income: Decimal,
    person_type: str,
    max_days_late: int = 0,
    noise: float = 0.0,
) -> int:
    """Score from income and own delinquency history, clipped to 300-900.

    ``noise`` is passed in (drawn by the caller) so the function stays pure.
    """
    income = float(monthly_income)
    if person_type == "PJ":
        income /= PJ_INCOME_SCALE
    income = max(income, 1.0)
    raw = SCORE_AT_ANCHOR + SCORE_PER_LOG_INCOME * math.log(income / SCORE_ANCHOR_INCOME)
    penalty = min(SCORE_PENALTY_PER_LATE_DAY * max(max_days_late, 0), SCORE_MAX_PENALTY)
    score = round(raw + noise - penalty)
    return max(SCORE_MIN, min(SCORE_MAX, score))


def draw_score_noise(rng: random.Random) -> float:
    return rng.gauss(0.0, SCORE_NOISE_SD)


# --- Rule 3: products ------------------------------------------------------------


@dataclass(frozen=True)
class Product:
    code: str
    name: str
    person_type: str
    base_rate: Decimal  # monthly
    max_spread: Decimal  # monthly, applied at the lowest score
    min_term: int
    max_term: int
    min_amount: Decimal
    max_amount: Decimal
    min_score: int


PRODUCTS: dict[str, Product] = {
    p.code: p
    for p in (
        Product(
            "CREDITO_PESSOAL", "Crédito pessoal", "PF",
            Decimal("0.035"), Decimal("0.030"), 6, 48,
            Decimal("1000"), Decimal("50000"), 450,
        ),
        Product(
            "CONSIGNADO", "Consignado", "PF",
            Decimal("0.017"), Decimal("0.006"), 12, 84,
            Decimal("2000"), Decimal("150000"), 350,
        ),
        Product(
            "VEICULO", "Financiamento de veículo", "PF",
            Decimal("0.015"), Decimal("0.012"), 12, 60,
            Decimal("15000"), Decimal("200000"), 550,
        ),
        Product(
            "CAPITAL_GIRO", "Capital de giro", "PJ",
            Decimal("0.019"), Decimal("0.020"), 6, 36,
            Decimal("10000"), Decimal("500000"), 500,
        ),
    )
}  # fmt: skip

PF_PRODUCT_MIX = (("CREDITO_PESSOAL", 0.5), ("CONSIGNADO", 0.3), ("VEICULO", 0.2))


def draw_product(rng: random.Random, person_type: str) -> Product:
    if person_type == "PJ":
        return PRODUCTS["CAPITAL_GIRO"]
    u = rng.random()
    acc = 0.0
    for code, weight in PF_PRODUCT_MIX:
        acc += weight
        if u < acc:
            return PRODUCTS[code]
    return PRODUCTS[PF_PRODUCT_MIX[-1][0]]


def draw_term(rng: random.Random, product: Product) -> int:
    return rng.randint(product.min_term, product.max_term)


def draw_requested_amount(rng: random.Random, product: Product, monthly_income: Decimal) -> Decimal:
    """Requested amount as a multiple of income, clamped to the product range."""
    multiple = rng.lognormvariate(math.log(4.0), 0.7)
    amount = Decimal(str(float(monthly_income) * multiple))
    amount = max(product.min_amount, min(product.max_amount, amount))
    # round to hundreds, like a real simulation screen
    return money((amount / 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * 100)


# --- Rule 4: rate ----------------------------------------------------------------


def monthly_rate(product: Product, score: int) -> Decimal:
    """Base rate plus a spread proportional to how far the score is from the top."""
    gap = Decimal(SCORE_MAX - score) / Decimal(SCORE_MAX - SCORE_MIN)
    gap = max(Decimal(0), min(Decimal(1), gap))
    return (product.base_rate + product.max_spread * gap).quantize(RATE_Q, rounding=ROUND_HALF_UP)


# --- Rule 6: Price table ---------------------------------------------------------


def price_installment(principal: Decimal, rate: Decimal, term: int) -> Decimal:
    """PMT = PV * i / (1 - (1 + i)^-n), rounded to cents."""
    if term <= 0:
        raise ValueError("term must be positive")
    if rate == 0:
        return money(principal / term)
    factor = (Decimal(1) + rate) ** (-term)
    return money(principal * rate / (Decimal(1) - factor))


@dataclass(frozen=True)
class ScheduleRow:
    number: int
    installment: Decimal
    interest: Decimal
    amortization: Decimal
    balance_after: Decimal


def price_schedule(principal: Decimal, rate: Decimal, term: int) -> list[ScheduleRow]:
    """Amortization schedule. The last installment absorbs the rounding residue."""
    pmt = price_installment(principal, rate, term)
    balance = money(principal)
    rows: list[ScheduleRow] = []
    for number in range(1, term + 1):
        interest = money(balance * rate)
        if number == term:
            amortization = balance
            installment = amortization + interest
        else:
            amortization = pmt - interest
            installment = pmt
        balance = balance - amortization
        rows.append(ScheduleRow(number, installment, interest, amortization, balance))
    return rows


# --- Rule 5: approval ------------------------------------------------------------

REFUSAL_INCOME = "COMPROMETIMENTO_RENDA"
REFUSAL_SCORE = "SCORE_MINIMO"


def income_commitment(installment: Decimal, monthly_income: Decimal) -> Decimal:
    return (installment / monthly_income).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


def approval_decision(
    installment: Decimal, monthly_income: Decimal, score: int, product: Product
) -> str | None:
    """Return ``None`` when approved, otherwise the refusal reason.

    Exactly 30% of income is still approved; so is a score equal to the minimum.
    The commitment is compared unrounded so that 30.004% is refused.
    """
    if score < product.min_score:
        return REFUSAL_SCORE
    if installment > monthly_income * MAX_INCOME_COMMITMENT:
        return REFUSAL_INCOME
    return None


# --- Rule 7: payment and delinquency ---------------------------------------------

# Monthly chance that an installment is paid late, for a customer with score 700.
LATE_BASE: dict[str, float] = {
    "CONSIGNADO": 0.004,  # deducted from payroll: almost never late
    "VEICULO": 0.05,
    "CAPITAL_GIRO": 0.06,
    "CREDITO_PESSOAL": 0.09,
}
LATE_SCORE_PIVOT = 700
LATE_MAX_PROBABILITY = 0.6

# When an installment is late: delay band (first day, last day) and its weight.
# ``None`` means the customer stops paying (default) and never pays this installment
# nor any later one, unless the contract is renegotiated (rule 8).
DELAY_BANDS: tuple[tuple[tuple[int, int] | None, float], ...] = (
    ((1, 30), 0.55),
    ((31, 60), 0.20),
    ((61, 90), 0.10),
    (None, 0.15),
)
EARLY_PAYMENT_MAX_DAYS = 5

DELINQUENCY_BANDS = ("EM_DIA", "1-30", "31-60", "61-90", "90+")


def late_probability(product_code: str, score: int) -> float:
    """Base chance of the product, scaled up as the score drops below the pivot."""
    factor = 1 + 2 * (LATE_SCORE_PIVOT - score) / 400
    factor = max(0.3, min(3.0, factor))
    return min(LATE_BASE[product_code] * factor, LATE_MAX_PROBABILITY)


def draw_delay(rng: random.Random) -> int | None:
    """Days late of one late installment, or ``None`` when the customer defaults."""
    u = rng.random()
    acc = 0.0
    for band, weight in DELAY_BANDS:
        acc += weight
        if u < acc:
            return None if band is None else rng.randint(*band)
    return None


def delinquency_band(days_late: int) -> str:
    if days_late <= 0:
        return "EM_DIA"
    if days_late <= 30:
        return "1-30"
    if days_late <= 60:
        return "31-60"
    if days_late <= 90:
        return "61-90"
    return "90+"


# --- Rule 8: renegotiation -------------------------------------------------------

RENEGOTIATION_TRIGGER_DAYS = 60
RENEGOTIATION_PROBABILITY = 0.4
RENEGOTIATION_EXTRA_TERM = 12
RENEGOTIATION_MAX_TERM = 120


def renegotiated_term(remaining_installments: int) -> int:
    """The new contract is always longer than what was left of the original one."""
    return min(remaining_installments + RENEGOTIATION_EXTRA_TERM, RENEGOTIATION_MAX_TERM)


# --- Rule 9: risk stage ----------------------------------------------------------


def risk_stage(days_late: int) -> int:
    """Didactic stage inspired by CMN Resolution 4,966 (not a real risk model)."""
    if days_late <= 30:
        return 1
    if days_late <= 90:
        return 2
    return 3


# --- Rule 10: registration change ------------------------------------------------

MONTHLY_CHANGE_RATE = 0.02
INCOME_CHANGE_PROBABILITY = 0.8  # otherwise only the branch changes
BRANCH_CHANGE_PROBABILITY = 0.3  # when the income changes, the branch may change too
INCOME_CHANGE_SIGMA = 0.25


def daily_change_rate(n_customers: int) -> float:
    """Expected registration changes per day so that about 2% change per month."""
    return n_customers * MONTHLY_CHANGE_RATE * 12 / 365


def changed_income(rng: random.Random, income: Decimal, person_type: str) -> Decimal:
    floor = PF_INCOME_FLOOR if person_type == "PF" else PJ_REVENUE_FLOOR
    value = float(income) * rng.lognormvariate(0.0, INCOME_CHANGE_SIGMA)
    return money(max(value, floor))


# --- Rule 11: seasonality --------------------------------------------------------

SEASONALITY: dict[int, float] = {1: 0.7, 12: 1.4}


def seasonality_factor(month: int) -> float:
    return SEASONALITY.get(month, 1.0)
