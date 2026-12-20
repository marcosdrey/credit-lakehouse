"""Fictional Brazilian tax ids (CPF and CNPJ) with valid check digits.

The numbers are random and belong to no one. They only pass the check-digit
algorithm, which the Silver layer validates.
"""

from __future__ import annotations

import random


def _cpf_digit(digits: list[int]) -> int:
    weight = len(digits) + 1
    total = sum(d * (weight - i) for i, d in enumerate(digits))
    rest = total % 11
    return 0 if rest < 2 else 11 - rest


def cpf_check_digits(base9: str) -> str:
    """Return the two CPF check digits for a 9-digit base."""
    digits = [int(c) for c in base9]
    first = _cpf_digit(digits)
    second = _cpf_digit([*digits, first])
    return f"{first}{second}"


def generate_cpf(rng: random.Random) -> str:
    """Random CPF with valid check digits, digits only (11 chars)."""
    while True:
        base = "".join(str(rng.randint(0, 9)) for _ in range(9))
        if len(set(base)) > 1:  # all-equal CPFs are invalid by convention
            return base + cpf_check_digits(base)


def is_valid_cpf(value: str) -> bool:
    digits = "".join(c for c in value if c.isdigit())
    if len(digits) != 11 or len(set(digits)) == 1:
        return False
    return cpf_check_digits(digits[:9]) == digits[9:]


def format_cpf(cpf: str) -> str:
    return f"{cpf[:3]}.{cpf[3:6]}.{cpf[6:9]}-{cpf[9:]}"


_CNPJ_W1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
_CNPJ_W2 = [6, *_CNPJ_W1]


def _cnpj_digit(digits: list[int], weights: list[int]) -> int:
    rest = sum(d * w for d, w in zip(digits, weights, strict=True)) % 11
    return 0 if rest < 2 else 11 - rest


def cnpj_check_digits(base12: str) -> str:
    digits = [int(c) for c in base12]
    first = _cnpj_digit(digits, _CNPJ_W1)
    second = _cnpj_digit([*digits, first], _CNPJ_W2)
    return f"{first}{second}"


def generate_cnpj(rng: random.Random) -> str:
    """Random CNPJ (head office, branch 0001) with valid check digits, 14 chars."""
    root = "".join(str(rng.randint(0, 9)) for _ in range(8))
    base = root + "0001"
    return base + cnpj_check_digits(base)


def is_valid_cnpj(value: str) -> bool:
    digits = "".join(c for c in value if c.isdigit())
    if len(digits) != 14 or len(set(digits)) == 1:
        return False
    return cnpj_check_digits(digits[:12]) == digits[12:]


def format_cnpj(cnpj: str) -> str:
    return f"{cnpj[:2]}.{cnpj[2:5]}.{cnpj[5:8]}/{cnpj[8:12]}-{cnpj[12:]}"
