"""Pure simulation: (seed, simulated date, customers) -> rows to write.

Nothing in this module touches a database, so the unit tests can check
determinism and the business rules without Databricks.
"""

from __future__ import annotations

import calendar
import hashlib
import json
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from generator import rules
from generator.documents import generate_cnpj, generate_cpf
from generator.rng import make_rng, poisson

DEFAULT_SEED = 42
DEFAULT_START_DATE = date(2024, 1, 1)
DEFAULT_CUSTOMERS = 5_000
DEFAULT_PROPOSALS_PER_DAY = 22.0  # about 8,000 per simulated year
N_BRANCHES = 20

_FIRST_NAMES = (
    "Ana", "Bruno", "Carla", "Daniel", "Eduarda", "Felipe", "Gabriela", "Henrique",
    "Isabela", "João", "Larissa", "Marcelo", "Natália", "Otávio", "Paula", "Rafael",
    "Sofia", "Thiago", "Vanessa", "Wagner",
)  # fmt: skip
_LAST_NAMES = (
    "Almeida", "Barbosa", "Cardoso", "Dias", "Esteves", "Ferreira", "Gomes", "Lima",
    "Martins", "Nogueira", "Oliveira", "Pereira", "Queiroz", "Ribeiro", "Santos", "Teixeira",
)  # fmt: skip
_BUSINESS = (
    "Comércio", "Serviços", "Transportes", "Alimentos", "Engenharia", "Tecnologia",
    "Confecções", "Distribuidora",
)  # fmt: skip


@dataclass(frozen=True)
class SimConfig:
    seed: int = DEFAULT_SEED
    start_date: date = DEFAULT_START_DATE
    n_customers: int = DEFAULT_CUSTOMERS
    proposals_per_day: float = DEFAULT_PROPOSALS_PER_DAY


@dataclass(frozen=True)
class Cliente:
    cliente_id: int
    tipo_pessoa: str
    cpf_cnpj: str
    nome: str
    renda_mensal: Decimal
    segmento: str
    agencia: str
    data_cadastro: date
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Proposta:
    proposta_id: str
    cliente_id: int
    produto: str
    data_proposta: date
    valor_solicitado: Decimal
    prazo_meses: int
    score_bureau: int
    taxa_mensal: Decimal
    valor_parcela: Decimal
    comprometimento_renda: Decimal
    status: str
    motivo_recusa: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Contrato:
    contrato_id: str
    proposta_id: str
    cliente_id: int
    produto: str
    data_origem: date
    safra: str
    valor_contratado: Decimal
    taxa_mensal: Decimal
    prazo_meses: int
    valor_parcela: Decimal
    status: str
    contrato_origem_id: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Parcela:
    contrato_id: str
    numero_parcela: int
    data_vencimento: date
    valor_parcela: Decimal
    valor_juros: Decimal
    valor_amortizacao: Decimal
    saldo_devedor: Decimal
    status: str
    data_pagamento: date | None
    created_at: datetime
    updated_at: datetime


@dataclass
class DayBatch:
    day: date
    propostas: list[Proposta] = field(default_factory=list)
    contratos: list[Contrato] = field(default_factory=list)
    parcelas: list[Parcela] = field(default_factory=list)


def add_months(d: date, months: int) -> date:
    """Same day ``months`` later, clamped to the last day of the target month."""
    total = d.month - 1 + months
    year, month = d.year + total // 12, total % 12 + 1
    return date(year, month, min(d.day, calendar.monthrange(year, month)[1]))


def sim_timestamp(day: date, seconds: int = 0) -> datetime:
    """Simulated business-hours timestamp. ``updated_at`` uses simulated time on purpose:
    it keeps the data deterministic and lets stage 1 extract by watermark."""
    return datetime.combine(day, time(8, 0)) + timedelta(seconds=seconds)


# --- Customers (rule 1) ----------------------------------------------------------


def generate_customer(config: SimConfig, cliente_id: int) -> Cliente:
    rng = make_rng(config.seed, "cliente", key=cliente_id)
    tipo = rules.draw_person_type(rng)
    renda = rules.draw_monthly_income(rng, tipo)
    if tipo == "PF":
        doc = generate_cpf(rng)
        nome = f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)} {rng.choice(_LAST_NAMES)}"
    else:
        doc = generate_cnpj(rng)
        nome = f"{rng.choice(_LAST_NAMES)} {rng.choice(_BUSINESS)} Ltda"
    agencia = f"{rng.randint(1, N_BRANCHES):04d}"
    data_cadastro = config.start_date - timedelta(days=rng.randint(30, 5 * 365))
    loaded_at = sim_timestamp(config.start_date - timedelta(days=1))
    return Cliente(
        cliente_id=cliente_id,
        tipo_pessoa=tipo,
        cpf_cnpj=doc,
        nome=nome,
        renda_mensal=renda,
        segmento=rules.segment_for(tipo, renda),
        agencia=agencia,
        data_cadastro=data_cadastro,
        created_at=loaded_at,
        updated_at=loaded_at,
    )


def generate_customers(config: SimConfig) -> list[Cliente]:
    return [generate_customer(config, i) for i in range(1, config.n_customers + 1)]


# --- One simulated day (rules 2 to 6) --------------------------------------------


def simulate_day(
    config: SimConfig,
    day: date,
    customers: dict[int, Cliente],
    max_days_late: dict[int, int] | None = None,
) -> DayBatch:
    """Generate the proposals, contracts and installments of one simulated day.

    ``customers`` is the current customer base (keyed by id); ``max_days_late`` the
    worst delinquency of each customer so far (empty until stage 1 adds payments).
    """
    max_days_late = max_days_late or {}
    batch = DayBatch(day=day)
    ids = sorted(customers)
    if not ids:
        return batch

    count_rng = make_rng(config.seed, "n_propostas", day)
    n_proposals = poisson(count_rng, config.proposals_per_day)

    for seq in range(1, n_proposals + 1):
        rng = make_rng(config.seed, "proposta", day, seq)
        cliente = customers[ids[rng.randrange(len(ids))]]
        product = rules.draw_product(rng, cliente.tipo_pessoa)
        term = rules.draw_term(rng, product)
        amount = rules.draw_requested_amount(rng, product, cliente.renda_mensal)
        score = rules.bureau_score(
            cliente.renda_mensal,
            cliente.tipo_pessoa,
            max_days_late.get(cliente.cliente_id, 0),
            rules.draw_score_noise(rng),
        )
        rate = rules.monthly_rate(product, score)
        pmt = rules.price_installment(amount, rate, term)
        refusal = rules.approval_decision(pmt, cliente.renda_mensal, score, product)
        ts = sim_timestamp(day, seconds=rng.randint(0, 10 * 3600))

        proposta_id = f"P{day:%Y%m%d}-{seq:04d}"
        batch.propostas.append(
            Proposta(
                proposta_id=proposta_id,
                cliente_id=cliente.cliente_id,
                produto=product.code,
                data_proposta=day,
                valor_solicitado=amount,
                prazo_meses=term,
                score_bureau=score,
                taxa_mensal=rate,
                valor_parcela=pmt,
                comprometimento_renda=rules.income_commitment(pmt, cliente.renda_mensal),
                status="RECUSADA" if refusal else "APROVADA",
                motivo_recusa=refusal,
                created_at=ts,
                updated_at=ts,
            )
        )
        if refusal:
            continue

        contrato_id = f"C{day:%Y%m%d}-{seq:04d}"
        batch.contratos.append(
            Contrato(
                contrato_id=contrato_id,
                proposta_id=proposta_id,
                cliente_id=cliente.cliente_id,
                produto=product.code,
                data_origem=day,
                safra=f"{day:%Y-%m}",
                valor_contratado=amount,
                taxa_mensal=rate,
                prazo_meses=term,
                valor_parcela=pmt,
                status="ATIVO",
                contrato_origem_id=None,
                created_at=ts,
                updated_at=ts,
            )
        )
        for row in rules.price_schedule(amount, rate, term):
            batch.parcelas.append(
                Parcela(
                    contrato_id=contrato_id,
                    numero_parcela=row.number,
                    data_vencimento=add_months(day, row.number),
                    valor_parcela=row.installment,
                    valor_juros=row.interest,
                    valor_amortizacao=row.amortization,
                    saldo_devedor=row.balance_after,
                    status="ABERTA",
                    data_pagamento=None,
                    created_at=ts,
                    updated_at=ts,
                )
            )
    return batch


def simulate_days(
    config: SimConfig, first_day: date, n_days: int
) -> tuple[list[Cliente], list[DayBatch]]:
    """In-memory run used by the tests: customers plus ``n_days`` batches."""
    customers = generate_customers(config)
    by_id = {c.cliente_id: c for c in customers}
    batches = [simulate_day(config, first_day + timedelta(days=i), by_id) for i in range(n_days)]
    return customers, batches


# --- Fingerprint -----------------------------------------------------------------


def _jsonable(value: object) -> object:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, date | datetime):
        return value.isoformat()
    return value


def rows_fingerprint(rows: list[dict]) -> str:
    """SHA-256 of rows, independent of their order. Used to compare two runs."""
    lines = sorted(
        json.dumps({k: _jsonable(v) for k, v in row.items()}, sort_keys=True, ensure_ascii=False)
        for row in rows
    )
    digest = hashlib.sha256()
    for line in lines:
        digest.update(line.encode("utf-8"))
        digest.update(b"\n")
    return digest.hexdigest()


def dataset_fingerprint(customers: list[Cliente], batches: list[DayBatch]) -> dict[str, str]:
    tables = {
        "clientes": [asdict(c) for c in customers],
        "propostas": [asdict(p) for b in batches for p in b.propostas],
        "contratos": [asdict(c) for b in batches for c in b.contratos],
        "parcelas": [asdict(p) for b in batches for p in b.parcelas],
    }
    return {name: rows_fingerprint(rows) for name, rows in tables.items()}
