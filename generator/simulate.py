"""Pure simulation: (seed, simulated date, state) -> rows and files to write.

Nothing in this module touches a database, so the unit tests can check
determinism and the business rules without Databricks.

The state of the simulation is small and can always be rebuilt from the tables:
the customers, the active contracts with their installments, and the score of the
proposal behind each contract. Each installment's payment plan (rule 7) is a pure
function of the contract, so it is recomputed instead of stored.
"""

from __future__ import annotations

import calendar
import hashlib
import json
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from generator import dirt, rules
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


@dataclass(frozen=True)
class Pagamento:
    pagamento_id: str
    contrato_id: str
    numero_parcela: int
    data_pagamento: date
    valor_pago: Decimal
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class EventoCobranca:
    evento_id: str
    contrato_id: str
    cliente_id: int
    data_evento: date
    canal: str
    anotacao: str | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class PlannedPayment:
    """When the customer really pays an installment, and when the core learns about it.

    ``pay_date`` is ``None`` when the customer defaulted. ``posted_on`` is usually the
    same day as ``pay_date``; rule 12 makes a few month-end payments arrive later.
    """

    pay_date: date | None
    posted_on: date | None


@dataclass
class ContractState:
    contrato: Contrato
    score: int
    parcelas: list[Parcela]
    plano: list[PlannedPayment]


@dataclass
class SimState:
    customers: dict[int, Cliente]
    contracts: dict[str, ContractState] = field(default_factory=dict)


@dataclass
class DayBatch:
    day: date
    clientes: list[Cliente] = field(default_factory=list)
    propostas: list[Proposta] = field(default_factory=list)
    contratos: list[Contrato] = field(default_factory=list)
    parcelas: list[Parcela] = field(default_factory=list)
    pagamentos: list[Pagamento] = field(default_factory=list)
    eventos_cobranca: list[EventoCobranca] = field(default_factory=list)
    # relative path inside the landing volume -> CSV text (only on month-end days)
    arquivos: dict[str, str] = field(default_factory=dict)


# Table name -> attribute of DayBatch, in foreign-key order.
TABLE_ORDER = ("clientes", "propostas", "contratos", "parcelas", "pagamentos", "eventos_cobranca")

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "clientes": ("cliente_id",),
    "propostas": ("proposta_id",),
    "contratos": ("contrato_id",),
    "parcelas": ("contrato_id", "numero_parcela"),
    "pagamentos": ("pagamento_id",),
    "eventos_cobranca": ("evento_id",),
}

ROW_TYPES = {
    "clientes": Cliente,
    "propostas": Proposta,
    "contratos": Contrato,
    "parcelas": Parcela,
    "pagamentos": Pagamento,
    "eventos_cobranca": EventoCobranca,
}

OPEN = ("ABERTA", "ATRASADA")


def add_months(d: date, months: int) -> date:
    """Same day ``months`` later, clamped to the last day of the target month."""
    total = d.month - 1 + months
    year, month = d.year + total // 12, total % 12 + 1
    return date(year, month, min(d.day, calendar.monthrange(year, month)[1]))


def is_month_end(day: date) -> bool:
    return (day + timedelta(days=1)).month != day.month


def sim_timestamp(day: date, seconds: int = 0) -> datetime:
    """Simulated business-hours timestamp. ``updated_at`` uses simulated time on purpose:
    it keeps the data deterministic and lets stage 1 extract by watermark."""
    return datetime.combine(day, time(8, 0)) + timedelta(seconds=seconds)


def _ts(config: SimConfig, stream: str, day: date, key: object) -> datetime:
    """Business-hours timestamp of one event, drawn from its own keyed stream."""
    return sim_timestamp(day, make_rng(config.seed, stream, day, key).randint(0, 10 * 3600))


# --- Customers (rule 1) ----------------------------------------------------------


def draw_branch(rng) -> str:
    return f"{rng.randint(1, N_BRANCHES):04d}"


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
    agencia = draw_branch(rng)
    data_cadastro = config.start_date - timedelta(days=rng.randint(30, 5 * 365))
    loaded_at = sim_timestamp(config.start_date - timedelta(days=1))
    return Cliente(
        cliente_id=cliente_id,
        tipo_pessoa=tipo,
        cpf_cnpj=dirt.stored_document(config.seed, cliente_id, doc),  # rule 12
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


def initial_state(config: SimConfig) -> SimState:
    return SimState(customers={c.cliente_id: c for c in generate_customers(config)})


# --- Rule 7: payment plan of a contract ------------------------------------------


def plan_payments(
    seed: int, contrato_id: str, produto: str, score: int, due_dates: list[date]
) -> list[PlannedPayment]:
    """Decide, once and for all, when each installment is paid and posted.

    Pure: it depends only on the contract, so it can be recomputed from the tables
    at any time. Rules applied, installment by installment:
    - with ``late_probability`` the installment is late; the delay comes from the bands
      (1-30, 31-60, 61-90 days) or the customer defaults and pays nothing else;
    - otherwise it is paid up to 5 days before the due date;
    - payments never go backwards in time: a customer who is late catches up in order;
    - rule 12: a payment in the last days of a month may be posted next month.
    """
    p_late = rules.late_probability(produto, score)
    plans: list[PlannedPayment] = []
    defaulted = False
    last_pay: date | None = None
    for numero, due in enumerate(due_dates, start=1):
        if defaulted:
            plans.append(PlannedPayment(None, None))
            continue
        key = f"{contrato_id}|{numero}"
        rng = make_rng(seed, "plano_pagamento", key=key)
        if rng.random() < p_late:
            delay = rules.draw_delay(rng)
            if delay is None:
                defaulted = True
                plans.append(PlannedPayment(None, None))
                continue
            pay = due + timedelta(days=delay)
        else:
            pay = due - timedelta(days=rng.randint(0, rules.EARLY_PAYMENT_MAX_DAYS))
        if last_pay is not None and pay < last_pay:
            pay = last_pay
        last_pay = pay
        posted = pay + timedelta(days=dirt.late_posting_lag(seed, key, pay))
        plans.append(PlannedPayment(pay, posted))
    return plans


def new_contract_state(
    config: SimConfig, contrato: Contrato, score: int, parcelas: list[Parcela]
) -> ContractState:
    parcelas = sorted(parcelas, key=lambda p: p.numero_parcela)
    plano = plan_payments(
        config.seed,
        contrato.contrato_id,
        contrato.produto,
        score,
        [p.data_vencimento for p in parcelas],
    )
    return ContractState(contrato=contrato, score=score, parcelas=parcelas, plano=plano)


def state_from_rows(
    config: SimConfig,
    customers: list[Cliente],
    active_contracts: list[Contrato],
    installments: list[Parcela],
    scores: dict[str, int],
) -> SimState:
    """Rebuild the simulation state from what is stored in the tables.

    ``scores`` maps proposta_id -> score_bureau of the proposal behind each contract.
    """
    by_contract: dict[str, list[Parcela]] = {}
    for p in installments:
        by_contract.setdefault(p.contrato_id, []).append(p)
    state = SimState(customers={c.cliente_id: c for c in customers})
    for c in active_contracts:
        state.contracts[c.contrato_id] = new_contract_state(
            config, c, scores[c.proposta_id], by_contract.get(c.contrato_id, [])
        )
    return state


def state_from_tables(config: SimConfig, tables: dict[str, list[dict]]) -> SimState:
    """Rebuild the state from table rows (dicts), as read from the database.

    ``tables`` needs ``clientes``, ``contratos``, ``parcelas`` and ``propostas``; rows of
    inactive contracts are ignored, so the caller may pass either everything or only
    what belongs to active contracts.
    """
    active = [Contrato(**r) for r in tables["contratos"] if r["status"] == "ATIVO"]
    active_ids = {c.contrato_id for c in active}
    proposal_ids = {c.proposta_id for c in active}
    scores = {
        r["proposta_id"]: r["score_bureau"]
        for r in tables["propostas"]
        if r["proposta_id"] in proposal_ids
    }
    installments = [Parcela(**r) for r in tables["parcelas"] if r["contrato_id"] in active_ids]
    customers = [Cliente(**r) for r in tables["clientes"]]
    return state_from_rows(config, customers, active, installments, scores)


def schedule_rows(contrato: Contrato, ts: datetime) -> list[Parcela]:
    return [
        Parcela(
            contrato_id=contrato.contrato_id,
            numero_parcela=row.number,
            data_vencimento=add_months(contrato.data_origem, row.number),
            valor_parcela=row.installment,
            valor_juros=row.interest,
            valor_amortizacao=row.amortization,
            saldo_devedor=row.balance_after,
            status="ABERTA",
            data_pagamento=None,
            created_at=ts,
            updated_at=ts,
        )
        for row in rules.price_schedule(
            contrato.valor_contratado, contrato.taxa_mensal, contrato.prazo_meses
        )
    ]


def days_late(cs: ContractState, day: date) -> int:
    """Days late as the core sees it: age of the oldest installment overdue and unpaid."""
    overdue = [
        p.data_vencimento for p in cs.parcelas if p.status in OPEN and p.data_vencimento < day
    ]
    return (day - min(overdue)).days if overdue else 0


# --- Rule 10: registration changes -----------------------------------------------


def _registration_changes(config: SimConfig, day: date, state: SimState, batch: DayBatch) -> None:
    ids = sorted(state.customers)
    rng = make_rng(config.seed, "cadastro", day)
    n_changes = poisson(rng, rules.daily_change_rate(len(ids)))
    chosen = sorted({ids[rng.randrange(len(ids))] for _ in range(n_changes)})
    for cliente_id in chosen:
        c = state.customers[cliente_id]
        r = make_rng(config.seed, "cadastro_cliente", day, cliente_id)
        renda, agencia = c.renda_mensal, c.agencia
        if r.random() < rules.INCOME_CHANGE_PROBABILITY:
            renda = rules.changed_income(r, renda, c.tipo_pessoa)
            if r.random() < rules.BRANCH_CHANGE_PROBABILITY:
                agencia = draw_branch(r)
        else:
            agencia = draw_branch(r)
        updated = replace(
            c,
            renda_mensal=renda,
            segmento=rules.segment_for(c.tipo_pessoa, renda),
            agencia=agencia,
            updated_at=_ts(config, "ts_cadastro", day, cliente_id),
        )
        state.customers[cliente_id] = updated
        batch.clientes.append(updated)


# --- Rules 7, 8 and 9: the life of the active contracts --------------------------

COLLECTION_DAYS = (5, 15, 30, 45, 60, 90, 120, 180)
COLLECTION_CHANNELS = {
    1: ("SMS", "EMAIL", "APP"),
    2: ("TELEFONE", "WHATSAPP"),
    3: ("TELEFONE", "CARTA", "ASSESSORIA"),
}
COLLECTION_NOTES = (
    "Cliente não atendeu a ligação.",
    "Cliente promete pagar até o dia {d}.",
    "Cliente informa que está desempregado e pede prazo.",
    "Cliente contesta o valor da parcela e pede segunda via.",
    "Cliente solicita renegociação da dívida.",
    "Recado deixado com familiar.",
    "Número inexistente, cadastro desatualizado.",
    "Cliente afirma que já pagou e vai enviar o comprovante.",
    "Cliente relata problema de saúde na família, sem previsão de pagamento.",
    "Empresa informa queda no faturamento e pede carência.",
)


def _collection_event(
    config: SimConfig, day: date, cs: ContractState, late: int, batch: DayBatch
) -> None:
    rng = make_rng(config.seed, "cobranca", day, cs.contrato.contrato_id)
    stage = rules.risk_stage(late)  # rule 9 decides how hard collection pushes
    note = None
    if rng.random() >= 0.1:  # 10% of contacts have no note
        note = rng.choice(COLLECTION_NOTES).format(d=rng.randint(1, 28))
    ts = _ts(config, "ts_cobranca", day, cs.contrato.contrato_id)
    batch.eventos_cobranca.append(
        EventoCobranca(
            evento_id=f"EV{day:%Y%m%d}-{cs.contrato.contrato_id}",
            contrato_id=cs.contrato.contrato_id,
            cliente_id=cs.contrato.cliente_id,
            data_evento=day,
            canal=rng.choice(COLLECTION_CHANNELS[stage]),
            anotacao=note,
            created_at=ts,
            updated_at=ts,
        )
    )


def _post_payment(
    config: SimConfig, day: date, cs: ContractState, i: int, changed: dict, batch: DayBatch
) -> None:
    parcela, plan = cs.parcelas[i], cs.plano[i]
    ts = _ts(config, "ts_pagamento", day, f"{parcela.contrato_id}|{parcela.numero_parcela}")
    paid = replace(parcela, status="PAGA", data_pagamento=plan.pay_date, updated_at=ts)
    cs.parcelas[i] = paid
    changed[(paid.contrato_id, paid.numero_parcela)] = paid
    batch.pagamentos.append(
        Pagamento(
            pagamento_id=f"PG-{paid.contrato_id}-{paid.numero_parcela:03d}",
            contrato_id=paid.contrato_id,
            numero_parcela=paid.numero_parcela,
            data_pagamento=plan.pay_date,
            valor_pago=paid.valor_parcela,
            created_at=ts,
            updated_at=ts,
        )
    )


def _renegotiate(
    config: SimConfig,
    day: date,
    cs: ContractState,
    late: int,
    seq: int,
    state: SimState,
    changed: dict,
    batch: DayBatch,
) -> ContractState:
    """Rule 8: close the late contract and open a longer one linked to it."""
    old = cs.contrato
    ts = sim_timestamp(day, 9 * 3600)
    # Payments already made but not yet posted are posted now, before closing.
    for i, plan in enumerate(cs.plano):
        if cs.parcelas[i].status in OPEN and plan.pay_date is not None and plan.pay_date <= day:
            _post_payment(config, day, cs, i, changed, batch)

    unpaid = [p for p in cs.parcelas if p.status in OPEN]
    overdue = sum((p.valor_parcela for p in unpaid if p.data_vencimento < day), Decimal(0))
    future = sum((p.valor_amortizacao for p in unpaid if p.data_vencimento >= day), Decimal(0))
    principal = rules.money(overdue + future)
    term = rules.renegotiated_term(len(unpaid))
    cliente = state.customers[old.cliente_id]
    score = rules.bureau_score(
        cliente.renda_mensal,
        cliente.tipo_pessoa,
        late,
        rules.draw_score_noise(make_rng(config.seed, "renegociacao_score", key=old.contrato_id)),
    )
    pmt = rules.price_installment(principal, old.taxa_mensal, term)

    proposta = Proposta(
        proposta_id=f"R{day:%Y%m%d}-{seq:04d}",
        cliente_id=old.cliente_id,
        produto=old.produto,
        data_proposta=day,
        valor_solicitado=principal,
        prazo_meses=term,
        score_bureau=score,
        taxa_mensal=old.taxa_mensal,
        valor_parcela=pmt,
        comprometimento_renda=rules.income_commitment(pmt, cliente.renda_mensal),
        status="APROVADA",  # a renegotiation is a recovery deal: no approval rules
        motivo_recusa=None,
        created_at=ts,
        updated_at=ts,
    )
    novo = Contrato(
        contrato_id=f"CR{day:%Y%m%d}-{seq:04d}",
        proposta_id=proposta.proposta_id,
        cliente_id=old.cliente_id,
        produto=old.produto,
        data_origem=day,
        safra=f"{day:%Y-%m}",
        valor_contratado=principal,
        taxa_mensal=old.taxa_mensal,
        prazo_meses=term,
        valor_parcela=pmt,
        status="ATIVO",
        contrato_origem_id=old.contrato_id,
        created_at=ts,
        updated_at=ts,
    )
    batch.propostas.append(proposta)
    batch.contratos.append(replace(old, status="RENEGOCIADO", updated_at=ts))
    batch.contratos.append(novo)
    for i, p in enumerate(cs.parcelas):
        if p.status in OPEN:
            cancelled = replace(p, status="RENEGOCIADA", updated_at=ts)
            cs.parcelas[i] = cancelled
            changed[(p.contrato_id, p.numero_parcela)] = cancelled
    parcelas = schedule_rows(novo, ts)
    for p in parcelas:
        changed[(p.contrato_id, p.numero_parcela)] = p
    return new_contract_state(config, novo, score, parcelas)


def _advance_contracts(
    config: SimConfig, day: date, state: SimState, batch: DayBatch
) -> dict[int, int]:
    """Post payments, mark late installments, collect, renegotiate and settle.

    Returns the worst days late of each customer, used by the score (rule 2).
    """
    changed: dict[tuple[str, int], Parcela] = {}
    worst: dict[int, int] = {}
    created: list[ContractState] = []
    seq = 0
    for contrato_id in sorted(state.contracts):
        cs = state.contracts[contrato_id]
        for i, plan in enumerate(cs.plano):
            if cs.parcelas[i].status in OPEN and plan.posted_on == day:
                _post_payment(config, day, cs, i, changed, batch)
        for i, p in enumerate(cs.parcelas):
            if p.status == "ABERTA" and p.data_vencimento < day:
                late_row = replace(p, status="ATRASADA", updated_at=sim_timestamp(day))
                cs.parcelas[i] = late_row
                changed[(p.contrato_id, p.numero_parcela)] = late_row

        late = days_late(cs, day)
        if late in COLLECTION_DAYS:
            _collection_event(config, day, cs, late, batch)

        reneg_rng = make_rng(config.seed, "renegociacao", key=contrato_id)
        if (
            late == rules.RENEGOTIATION_TRIGGER_DAYS
            and reneg_rng.random() < rules.RENEGOTIATION_PROBABILITY
        ):
            seq += 1
            created.append(_renegotiate(config, day, cs, late, seq, state, changed, batch))
            del state.contracts[contrato_id]
            late = 0
        elif all(p.status == "PAGA" for p in cs.parcelas):
            batch.contratos.append(
                replace(cs.contrato, status="LIQUIDADO", updated_at=sim_timestamp(day, 9 * 3600))
            )
            del state.contracts[contrato_id]
        cliente_id = cs.contrato.cliente_id
        worst[cliente_id] = max(worst.get(cliente_id, 0), late)

    for cs in created:
        state.contracts[cs.contrato.contrato_id] = cs
    batch.parcelas.extend(changed[k] for k in sorted(changed))
    return worst


# --- New proposals (rules 2 to 6 and 11) -----------------------------------------


def _new_proposals(
    config: SimConfig, day: date, state: SimState, worst: dict[int, int], batch: DayBatch
) -> None:
    ids = sorted(state.customers)
    if not ids:
        return
    count_rng = make_rng(config.seed, "n_propostas", day)
    rate = config.proposals_per_day * rules.seasonality_factor(day.month)
    n_proposals = poisson(count_rng, rate)

    for seq in range(1, n_proposals + 1):
        rng = make_rng(config.seed, "proposta", day, seq)
        cliente = state.customers[ids[rng.randrange(len(ids))]]
        product = rules.draw_product(rng, cliente.tipo_pessoa)
        term = rules.draw_term(rng, product)
        amount = rules.draw_requested_amount(rng, product, cliente.renda_mensal)
        score = rules.bureau_score(
            cliente.renda_mensal,
            cliente.tipo_pessoa,
            worst.get(cliente.cliente_id, 0),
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

        contrato = Contrato(
            contrato_id=f"C{day:%Y%m%d}-{seq:04d}",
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
        parcelas = schedule_rows(contrato, ts)
        batch.contratos.append(contrato)
        batch.parcelas.extend(parcelas)
        state.contracts[contrato.contrato_id] = new_contract_state(
            config, contrato, score, parcelas
        )


def _orphan_payment(config: SimConfig, day: date, batch: DayBatch) -> None:
    orphan = dirt.orphan_payment(config.seed, day)
    if orphan is None:
        return
    ts = _ts(config, "ts_pagamento_orfao", day, 0)
    batch.pagamentos.append(Pagamento(data_pagamento=day, created_at=ts, updated_at=ts, **orphan))


# --- One simulated day -----------------------------------------------------------


def simulate_day(config: SimConfig, day: date, state: SimState) -> DayBatch:
    """Generate everything that happens on one simulated day and update ``state``.

    Order: registration changes (rule 10), the life of the active contracts
    (rules 7 to 9), new proposals (rules 2 to 6, 11), dirt (rule 12) and, on the
    last day of the month, the monthly files.
    """
    from generator.monthly_files import monthly_files

    batch = DayBatch(day=day)
    _registration_changes(config, day, state, batch)
    worst = _advance_contracts(config, day, state, batch)
    _new_proposals(config, day, state, worst, batch)
    _orphan_payment(config, day, batch)
    if is_month_end(day):
        batch.arquivos = monthly_files(config, day, state)
    return batch


def simulate_days(
    config: SimConfig, first_day: date, n_days: int, state: SimState | None = None
) -> tuple[list[Cliente], list[DayBatch]]:
    """In-memory run used by the tests: initial customers plus ``n_days`` batches."""
    state = state or initial_state(config)
    customers = list(state.customers.values())
    batches = [simulate_day(config, first_day + timedelta(days=i), state) for i in range(n_days)]
    return customers, batches


def final_tables(customers: list[Cliente], batches: list[DayBatch]) -> dict[str, list[dict]]:
    """What the tables contain after applying every batch as upserts, in order."""
    tables: dict[str, dict[tuple, dict]] = {t: {} for t in TABLE_ORDER}
    for c in customers:
        tables["clientes"][(c.cliente_id,)] = asdict(c)
    for b in batches:
        for t in TABLE_ORDER:
            for row in getattr(b, t):
                d = asdict(row)
                tables[t][tuple(d[k] for k in PRIMARY_KEYS[t])] = d
    return {t: list(rows.values()) for t, rows in tables.items()}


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
    """Fingerprint of the final content of every table, plus the monthly files."""
    tables = final_tables(customers, batches)
    result = {name: rows_fingerprint(rows) for name, rows in tables.items()}
    files = [{"path": p, "content": c} for b in batches for p, c in b.arquivos.items()]
    result["arquivos"] = rows_fingerprint(files)
    return result
