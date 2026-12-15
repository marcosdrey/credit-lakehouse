"""Deterministic randomness.

Every random draw comes from a ``random.Random`` seeded with a string built from
the base seed, the simulated date and a stream name. The result therefore depends
only on *what* is being generated, never on the order of the calls or on how many
other draws happened before. Seeding ``random.Random`` with a ``str`` hashes it
with SHA-512, which is stable across processes and machines (unlike ``hash()``).
"""

from __future__ import annotations

import math
import random
from datetime import date


def make_rng(
    seed: int, stream: str, day: date | None = None, key: int | str | None = None
) -> random.Random:
    """Return an independent generator for one (seed, stream, day, key) combination."""
    parts = [str(seed), stream]
    if day is not None:
        parts.append(day.isoformat())
    if key is not None:
        parts.append(str(key))
    return random.Random("|".join(parts))


def poisson(rng: random.Random, lam: float) -> int:
    """Poisson draw (Knuth's algorithm). Fine for the small daily rates we use."""
    if lam <= 0:
        return 0
    limit = math.exp(-lam)
    k = 0
    p = 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1
