"""Columns, types and comments of every table the Silver pipeline publishes.

One source of truth for two things:

- the ``schema`` (DDL with ``COMMENT``) handed to the pipeline, so every table and
  column shows its description in Unity Catalog (discovery and lineage);
- the final ``select`` of each dataset (``conform``), which casts every column to the
  declared type, so the data always matches the declared schema.

Pure Python: no Spark import, so the unit tests can check it anywhere.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    comment: str


@dataclass(frozen=True)
class TableSpec:
    name: str
    comment: str
    columns: tuple[Column, ...]

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def ddl(self, masks: dict[str, str] | None = None) -> str:
        """'col TYPE COMMENT '...', ...' as accepted by the ``schema`` argument.

        ``masks`` maps a column to a mask function (``catalog.schema.function``) and adds
        the ``MASK`` clause a pipeline table takes in its schema.
        """
        masks = masks or {}
        unknown = set(masks) - set(self.column_names)
        if unknown:
            raise ValueError(f"masks for columns not in {self.name}: {sorted(unknown)}")
        parts = [
            f"`{c.name}` {c.type} COMMENT '{_escape(c.comment)}'"
            + (f" MASK {masks[c.name]}" if c.name in masks else "")
            for c in self.columns
        ]
        return ", ".join(parts)


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("'", "\\'")


def _c(name: str, type_: str, comment: str) -> Column:
    return Column(name, type_, comment)


# --- columns shared by many tables ---------------------------------------------------

INGESTED = _c("_ingestao_em", "TIMESTAMP", "When the row reached Bronze (lineage)")
CREATED = _c("created_at", "TIMESTAMP", "When the row was created in the credit core")
UPDATED = _c(
    "updated_at", "TIMESTAMP", "Last change in the credit core; orders the changes (sequence_by)"
)
REASON = _c(
    "motivo_quarentena", "STRING", "Comma-separated names of the quality rules the row breaks"
)
FILE = _c("_arquivo_origem", "STRING", "Monthly file the row came from (lineage)")
MONTH = _c("mes_referencia", "STRING", "Reference month, yyyy-MM")


# --- Lakebase entities -----------------------------------------------------------------

CLIENTE_ID = _c("cliente_id", "INT", "Customer id in the credit core (natural key)")
CLIENTE_CORE = (
    CLIENTE_ID,
    _c("tipo_pessoa", "STRING", "PF (individual) or PJ (company)"),
    _c("cpf_cnpj", "STRING", "Fictional CPF (PF) or CNPJ (PJ), digits only, check digits valid"),
    _c("nome", "STRING", "Customer name (fictional)"),
    _c("renda_mensal", "DECIMAL(14,2)", "Monthly income (PF) or revenue (PJ) in BRL"),
    _c("segmento", "STRING", "Varejo, Prime or Empresas, derived from income"),
    _c("agencia", "STRING", "Branch code (4 digits)"),
    _c("data_cadastro", "DATE", "Date the customer joined"),
)

CLIENTES = TableSpec(
    "clientes",
    "Current registration of each customer (SCD type 1): CPF/CNPJ standardized and validated",
    (
        *CLIENTE_CORE,
        _c("documento_com_mascara", "BOOLEAN", "True when the core stored the CPF/CNPJ masked"),
        CREATED,
        UPDATED,
        INGESTED,
    ),
)

CLIENTES_QUARENTENA = TableSpec(
    "clientes_quarentena",
    "Customer changes rejected by the Silver rules (invalid CPF/CNPJ), with the reason",
    (
        CLIENTE_ID,
        _c("tipo_pessoa", "STRING", "PF or PJ"),
        _c("cpf_cnpj_origem", "STRING", "CPF/CNPJ exactly as stored in the core"),
        _c("cpf_cnpj", "STRING", "CPF/CNPJ after removing the mask"),
        _c("renda_mensal", "DECIMAL(14,2)", "Monthly income in BRL"),
        UPDATED,
        INGESTED,
        REASON,
    ),
)

CLIENTES_HISTORICO = TableSpec(
    "clientes_historico",
    "Customer history (SCD type 2, written by AUTO CDC): a new version when income, segment "
    "or branch changes. Current version: __END_AT IS NULL. gold.dim_cliente reads it",
    (
        *CLIENTE_CORE,
        UPDATED,
        _c("__START_AT", "TIMESTAMP", "Version valid from (updated_at of the change)"),
        _c("__END_AT", "TIMESTAMP", "Version valid until (exclusive); null for the current one"),
    ),
)

PROPOSTAS = TableSpec(
    "propostas",
    "Credit proposals, approved and refused (rules 2 to 6)",
    (
        _c("proposta_id", "STRING", "Proposal id (natural key)"),
        CLIENTE_ID,
        _c("produto", "STRING", "Credit product"),
        _c("data_proposta", "DATE", "Date of the proposal"),
        _c("valor_solicitado", "DECIMAL(14,2)", "Requested amount in BRL"),
        _c("prazo_meses", "INT", "Term in months"),
        _c("score_bureau", "INT", "Bureau score at the proposal (300 to 900)"),
        _c("taxa_mensal", "DECIMAL(8,6)", "Monthly interest rate offered"),
        _c("valor_parcela", "DECIMAL(14,2)", "Installment by the Price table"),
        _c("comprometimento_renda", "DECIMAL(8,4)", "Installment divided by monthly income"),
        _c("status", "STRING", "APROVADA or RECUSADA"),
        _c("motivo_recusa", "STRING", "Why it was refused; null when approved"),
        CREATED,
        UPDATED,
        INGESTED,
    ),
)

CONTRATO_ID = _c("contrato_id", "STRING", "Contract id")
CONTRATOS = TableSpec(
    "contratos",
    "Credit contracts (approved proposals and renegotiations); data_origem defines the vintage",
    (
        _c("contrato_id", "STRING", "Contract id (natural key)"),
        _c("proposta_id", "STRING", "Proposal that originated the contract"),
        CLIENTE_ID,
        _c("produto", "STRING", "Credit product"),
        _c("data_origem", "DATE", "Origination date"),
        _c("safra", "STRING", "Vintage, yyyy-MM of data_origem"),
        _c("valor_contratado", "DECIMAL(14,2)", "Principal in BRL"),
        _c("taxa_mensal", "DECIMAL(8,6)", "Monthly interest rate"),
        _c("prazo_meses", "INT", "Term in months"),
        _c("valor_parcela", "DECIMAL(14,2)", "Installment by the Price table"),
        _c("status", "STRING", "Contract status"),
        _c("contrato_origem_id", "STRING", "Original contract when this one is a renegotiation"),
        CREATED,
        UPDATED,
        INGESTED,
    ),
)

PARCELAS = TableSpec(
    "parcelas",
    "Installments of each contract with the Price amortization schedule and payment status",
    (
        CONTRATO_ID,
        _c("numero_parcela", "INT", "Installment number (key with contrato_id)"),
        _c("data_vencimento", "DATE", "Due date"),
        _c("valor_parcela", "DECIMAL(14,2)", "Installment amount"),
        _c("valor_juros", "DECIMAL(14,2)", "Interest part"),
        _c("valor_amortizacao", "DECIMAL(14,2)", "Principal part"),
        _c("saldo_devedor", "DECIMAL(14,2)", "Outstanding principal after this installment"),
        _c("status", "STRING", "Installment status"),
        _c("data_pagamento", "DATE", "Payment date; null while unpaid"),
        CREATED,
        UPDATED,
        INGESTED,
    ),
)

PAGAMENTO_BASE = (
    _c("pagamento_id", "STRING", "Payment id (natural key)"),
    CONTRATO_ID,
    _c("numero_parcela", "INT", "Installment paid"),
    _c("data_pagamento", "DATE", "Date the customer paid"),
    _c("valor_pago", "DECIMAL(14,2)", "Amount paid in BRL"),
    _c("created_at", "TIMESTAMP", "When the payment reached the credit core"),
    UPDATED,
    INGESTED,
)

PAGAMENTOS = TableSpec(
    "pagamentos",
    "Payments whose contract exists; late postings flagged for the Gold month reprocessing",
    (
        *PAGAMENTO_BASE,
        _c(
            "chegou_apos_fechamento",
            "BOOLEAN",
            "True when the payment reached the core in a month after the one it belongs to",
        ),
        _c(
            "mes_reprocessar",
            "DATE",
            "First day of the closed month the Gold must recompute; null when not late",
        ),
    ),
)

PAGAMENTOS_QUARENTENA = TableSpec(
    "pagamentos_quarentena",
    "Payments rejected by the Silver rules (contract not found), with the reason",
    (*PAGAMENTO_BASE, REASON),
)

EVENTOS_COBRANCA = TableSpec(
    "eventos_cobranca",
    "Collection contacts with the free-text note (classified with AI in the AI bonus)",
    (
        _c("evento_id", "STRING", "Event id (natural key)"),
        CONTRATO_ID,
        CLIENTE_ID,
        _c("data_evento", "DATE", "Date of the contact"),
        _c("canal", "STRING", "Contact channel"),
        _c("anotacao", "STRING", "Free-text note of the collector"),
        CREATED,
        UPDATED,
        INGESTED,
    ),
)

# --- monthly files -----------------------------------------------------------------------

FILE_CLIENTE = _c("cliente_id", "BIGINT", "Customer id")
FILE_DOC = _c("cpf_cnpj", "STRING", "CPF/CNPJ, digits only")

BUREAU_MENSAL = TableSpec(
    "bureau_mensal",
    "Monthly bureau file, one row per customer and month (duplicates removed, date parsed)",
    (
        FILE_CLIENTE,
        FILE_DOC,
        MONTH,
        _c("data_referencia", "DATE", "Reference date, parsed from yyyy-MM-dd or dd/MM/yyyy"),
        _c("score", "INT", "Bureau score (300 to 900)"),
        _c("qtd_consultas_90d", "INT", "Credit inquiries in the last 90 days"),
        _c("possui_restricao", "BOOLEAN", "True when the customer has a restriction (S/N)"),
        FILE,
        INGESTED,
    ),
)

BUREAU_MENSAL_QUARENTENA = TableSpec(
    "bureau_mensal_quarentena",
    "Bureau rows whose reference date matches none of the known formats",
    (
        FILE_CLIENTE,
        MONTH,
        _c("data_referencia_texto", "STRING", "Reference date exactly as in the file"),
        FILE,
        INGESTED,
        REASON,
    ),
)

SCR_MERCADO_MENSAL = TableSpec(
    "scr_mercado_mensal",
    "Monthly market (SCR-like) file, one row per customer and month (duplicates removed)",
    (
        FILE_CLIENTE,
        FILE_DOC,
        MONTH,
        _c("carteira_instituicao", "DECIMAL(14,2)", "Portfolio with this institution in BRL"),
        _c("vencido_instituicao", "DECIMAL(14,2)", "Overdue amount with this institution"),
        _c("dias_atraso_max", "INT", "Max days past due with this institution"),
        _c("carteira_outras_instituicoes", "DECIMAL(14,2)", "Portfolio with other institutions"),
        _c("qtd_instituicoes", "INT", "Number of institutions with exposure"),
        _c(
            "limite_credito_mercado",
            "DECIMAL(14,2)",
            "Market credit limit; column added to the file in 2024-03 (null before)",
        ),
        FILE,
        INGESTED,
    ),
)

SCR_MERCADO_MENSAL_QUARENTENA = TableSpec(
    "scr_mercado_mensal_quarentena",
    "SCR rows with data the schema could not hold (_rescued_data not null)",
    (
        FILE_CLIENTE,
        MONTH,
        _c("_rescued_data", "STRING", "JSON with the values Auto Loader could not fit"),
        FILE,
        INGESTED,
        REASON,
    ),
)

PUBLISHED = (
    CLIENTES,
    CLIENTES_QUARENTENA,
    PROPOSTAS,
    CONTRATOS,
    PARCELAS,
    PAGAMENTOS,
    PAGAMENTOS_QUARENTENA,
    EVENTOS_COBRANCA,
    CLIENTES_HISTORICO,
    BUREAU_MENSAL,
    BUREAU_MENSAL_QUARENTENA,
    SCR_MERCADO_MENSAL,
    SCR_MERCADO_MENSAL_QUARENTENA,
)
