"""Columns, types and comments of every Gold table (star schema, products, reconciliation).

Same idea as ``credit_lakehouse.silver.schemas``: one source of truth for the DDL (with
comments, for discovery in Unity Catalog) and for the final ``select`` of each dataset.
The data contracts in ``contracts/`` repeat the product schemas for consumers; a unit
test keeps both in sync. Grain and keys of each table: ADR 0008.
"""

from __future__ import annotations

from credit_lakehouse.silver.schemas import Column, TableSpec


def _c(name: str, type_: str, comment: str) -> Column:
    return Column(name, type_, comment)


MONEY = "DECIMAL(18,2)"
PROCESSED = _c("_processado_em", "TIMESTAMP", "When the gold_incremental task wrote the row")
MES = _c("mes_referencia", "STRING", "Closed reference month, yyyy-MM")

SK_CLIENTE = _c(
    "sk_cliente", "BIGINT", "Surrogate key of the customer version (dim_cliente); -1 unknown"
)
SK_PRODUTO = _c("sk_produto", "INT", "Surrogate key of the product (dim_produto); -1 unknown")
SK_SAFRA = _c("sk_safra", "INT", "Surrogate key of the vintage (dim_safra), yyyymm; -1 unknown")

# --- dimensions (materialized views in the pipeline) -----------------------------------

DIM_CLIENTE = TableSpec(
    "dim_cliente",
    "Customer dimension (SCD type 2): one row per version, surrogate key per version. "
    "Built from silver.clientes_historico; row -1 is the unknown member",
    (
        SK_CLIENTE,
        _c("cliente_id", "INT", "Customer id in the credit core (natural key)"),
        _c("tipo_pessoa", "STRING", "PF (individual) or PJ (company)"),
        _c("cpf_cnpj", "STRING", "Fictional CPF/CNPJ, digits only (PII)"),
        _c("nome", "STRING", "Customer name (fictional)"),
        _c("renda_mensal", "DECIMAL(14,2)", "Monthly income (PF) or revenue (PJ) in BRL (PII)"),
        _c("segmento", "STRING", "Varejo, Prime or Empresas"),
        _c("agencia", "STRING", "Branch code (4 digits)"),
        _c("data_cadastro", "DATE", "Date the customer joined"),
        _c("valido_de", "TIMESTAMP", "Version valid from (inclusive)"),
        _c("valido_ate", "TIMESTAMP", "Version valid until (exclusive); null for the current"),
        _c("versao_atual", "BOOLEAN", "True for the current version of the customer"),
    ),
)

DIM_PRODUTO = TableSpec(
    "dim_produto",
    "Credit products (rule 3), surrogate keys fixed in credit_lakehouse.gold.catalog",
    (
        SK_PRODUTO,
        _c("produto", "STRING", "Product code (natural key)"),
        _c("nome_produto", "STRING", "Product name"),
        _c("tipo_pessoa", "STRING", "PF or PJ"),
        _c("modalidade", "STRING", "Kind of credit"),
    ),
)

DIM_TEMPO = TableSpec(
    "dim_tempo",
    "Calendar, one row per day, covering every year with contracts or payments",
    (
        _c("sk_tempo", "INT", "Surrogate key, yyyymmdd"),
        _c("data", "DATE", "Calendar date"),
        _c("ano", "INT", "Year"),
        _c("trimestre", "INT", "Quarter (1 to 4)"),
        _c("mes", "INT", "Month (1 to 12)"),
        _c("nome_mes", "STRING", "Month name in Portuguese"),
        _c("ano_mes", "STRING", "yyyy-MM"),
        _c("dia", "INT", "Day of the month"),
        _c("dia_semana", "INT", "Day of the week, 1 = Sunday to 7 = Saturday"),
        _c("fim_de_mes", "BOOLEAN", "True on the last day of the month"),
    ),
)

DIM_SAFRA = TableSpec(
    "dim_safra",
    "Vintages (month of origination of the contracts); row -1 is the unknown member",
    (
        SK_SAFRA,
        _c("safra", "STRING", "Vintage, yyyy-MM"),
        _c("ano", "INT", "Year of the vintage"),
        _c("trimestre", "INT", "Quarter of the vintage"),
        _c("mes", "INT", "Month of the vintage"),
        _c("data_inicio", "DATE", "First day of the vintage month"),
    ),
)

# --- facts -------------------------------------------------------------------------------

FCT_PAGAMENTOS = TableSpec(
    "fct_pagamentos",
    "One row per valid payment, linked to the customer version valid on the payment date",
    (
        _c("pagamento_id", "STRING", "Payment id (degenerate dimension, key)"),
        _c("contrato_id", "STRING", "Contract id (degenerate dimension)"),
        _c("numero_parcela", "INT", "Installment paid"),
        SK_CLIENTE,
        SK_PRODUTO,
        SK_SAFRA,
        _c("sk_tempo", "INT", "Payment date (dim_tempo), yyyymmdd"),
        _c("data_pagamento", "DATE", "Date the customer paid"),
        _c("data_vencimento", "DATE", "Due date of the installment; null if not found"),
        _c("valor_pago", MONEY, "Amount paid in BRL"),
        _c("dias_atraso_pagamento", "INT", "Days between due date and payment (negative: early)"),
        _c("chegou_apos_fechamento", "BOOLEAN", "Reached the core after the month closed"),
    ),
)

FCT_CARTEIRA_MENSAL = TableSpec(
    "fct_carteira_mensal",
    "One row per contract and closed month with outstanding principal at the month end. "
    "Rewritten only for the affected months (MERGE)",
    (
        _c("contrato_id", "STRING", "Contract id (degenerate dimension, key with the month)"),
        MES,
        _c("data_referencia", "DATE", "Last day of the reference month"),
        _c("sk_tempo", "INT", "Last day of the month (dim_tempo), yyyymmdd"),
        SK_CLIENTE,
        SK_PRODUTO,
        SK_SAFRA,
        _c("cliente_id", "INT", "Customer natural key, kept for the reconciliation by customer"),
        _c(
            "segmento",
            "STRING",
            "Customer segment at the month end (the dim_cliente version of sk_cliente)",
        ),
        _c("saldo_devedor", MONEY, "Principal of every installment still open at the month end"),
        _c("saldo_vencido", MONEY, "Part of the balance whose due date has passed"),
        _c("dias_atraso", "INT", "Days since the oldest overdue open installment; 0 if none"),
        _c("qtd_parcelas_atraso", "INT", "Overdue open installments"),
        _c("faixa_atraso", "STRING", "EM_DIA, 1-30, 31-60, 61-90 or 90+ (rule 7)"),
        _c("estagio_risco", "INT", "Risk stage 1, 2 or 3 (rule 9, didactic)"),
        _c("meses_desde_origem", "INT", "Months on book: months between vintage and reference"),
        PROCESSED,
    ),
)

# --- parameters, products and reconciliation ---------------------------------------------

PARAMETROS_RISCO = TableSpec(
    "parametros_risco",
    "Didactic PD and LGD per delinquency band (not a risk model), from parametros_risco.csv",
    (
        _c("faixa_atraso", "STRING", "Delinquency band (key)"),
        _c("estagio_risco", "INT", "Risk stage of the band"),
        _c("pd", "DECIMAL(6,4)", "Probability of default, 0 to 1"),
        _c("lgd", "DECIMAL(6,4)", "Loss given default, 0 to 1"),
        _c("descricao", "STRING", "What the band means"),
    ),
)

CARTEIRA_POR_SAFRA = TableSpec(
    "carteira_por_safra",
    "Data product: how each vintage behaves month after month (balance and over-90)",
    (
        _c("safra", "STRING", "Vintage, yyyy-MM"),
        MES,
        _c("meses_desde_origem", "INT", "Months on book"),
        _c("qtd_contratos", "BIGINT", "Contracts with balance"),
        _c("saldo_devedor", MONEY, "Outstanding principal in BRL"),
        _c("saldo_vencido", MONEY, "Overdue principal in BRL"),
        _c("saldo_over90", MONEY, "Balance of contracts more than 90 days late"),
        _c("pct_over90", "DECIMAL(9,4)", "saldo_over90 / saldo_devedor * 100"),
        PROCESSED,
    ),
)

INADIMPLENCIA_OVER90 = TableSpec(
    "inadimplencia_over90",
    "Data product: share of the portfolio more than 90 days late, by product and segment",
    (
        MES,
        _c("produto", "STRING", "Product code"),
        _c("segmento", "STRING", "Customer segment at the month end"),
        _c("qtd_contratos", "BIGINT", "Contracts with balance"),
        _c("qtd_contratos_over90", "BIGINT", "Contracts more than 90 days late"),
        _c("saldo_devedor", MONEY, "Outstanding principal in BRL"),
        _c("saldo_over90", MONEY, "Balance of contracts more than 90 days late"),
        _c("pct_over90", "DECIMAL(9,4)", "saldo_over90 / saldo_devedor * 100"),
        PROCESSED,
    ),
)

PROVISAO_PERDA_ESPERADA = TableSpec(
    "provisao_perda_esperada",
    "Data product: didactic expected loss PD x LGD x EAD by product and risk stage",
    (
        MES,
        _c("produto", "STRING", "Product code"),
        _c("estagio_risco", "INT", "Risk stage 1, 2 or 3"),
        _c("faixa_atraso", "STRING", "Delinquency band"),
        _c("qtd_contratos", "BIGINT", "Contracts in the group"),
        _c("ead", MONEY, "Exposure at default: outstanding principal in BRL"),
        _c("pd", "DECIMAL(6,4)", "Probability of default of the band"),
        _c("lgd", "DECIMAL(6,4)", "Loss given default of the band"),
        _c("perda_esperada", MONEY, "ead * pd * lgd in BRL"),
        PROCESSED,
    ),
)

RECONCILIACAO = TableSpec(
    "reconciliacao",
    "Portfolio computed from the core vs the SCR and bureau files, by customer and month. "
    "Every difference has a known reason, or the row is DIVERGENTE (a failure)",
    (
        _c("cliente_id", "INT", "Customer id"),
        MES,
        _c("saldo_gold", MONEY, "Balance from fct_carteira_mensal"),
        _c("saldo_scr", MONEY, "carteira_instituicao of scr_mercado_mensal"),
        _c("diferenca_saldo", MONEY, "saldo_gold - saldo_scr"),
        _c("vencido_gold", MONEY, "Overdue balance from fct_carteira_mensal"),
        _c("vencido_scr", MONEY, "vencido_instituicao of scr_mercado_mensal"),
        _c("dias_atraso_gold", "INT", "Worst days late of the customer in the Gold"),
        _c("dias_atraso_scr", "INT", "dias_atraso_max of scr_mercado_mensal"),
        _c("restricao_bureau", "BOOLEAN", "possui_restricao of bureau_mensal"),
        _c("status", "STRING", "FECHADO, EXPLICADO or DIVERGENTE"),
        _c("motivo", "STRING", "Known rule that explains the difference; null when FECHADO"),
        PROCESSED,
    ),
)

CLIENTE_RESUMO = TableSpec(
    "cliente_resumo",
    "Data product served to the app (synced to Lakebase): one row per customer with the "
    "position at the last closed month. CPF/CNPJ is stored already masked, no income",
    (
        _c("cliente_id", "INT", "Customer id (key)"),
        _c("nome", "STRING", "Customer name (fictional)"),
        _c("cpf_cnpj_mascarado", "STRING", "CPF/CNPJ with only the last two digits"),
        _c("tipo_pessoa", "STRING", "PF (individual) or PJ (company)"),
        _c("segmento", "STRING", "Current segment of the customer"),
        _c("agencia", "STRING", "Current branch code"),
        _c("mes_referencia", "STRING", "Last closed month, yyyy-MM; null before the first"),
        _c("qtd_contratos", "BIGINT", "Contracts with balance"),
        _c("qtd_contratos_over90", "BIGINT", "Contracts more than 90 days late"),
        _c("saldo_devedor", MONEY, "Outstanding principal in BRL"),
        _c("saldo_vencido", MONEY, "Overdue principal in BRL"),
        _c("saldo_over90", MONEY, "Balance of contracts more than 90 days late"),
        _c("dias_atraso", "INT", "Worst days late among the contracts"),
        _c("estagio_risco", "INT", "Worst risk stage; null without contracts"),
        _c(
            "perda_esperada",
            "DECIMAL(28,10)",
            "Didactic PD x LGD x EAD, not rounded so the sum of customers is exact",
        ),
        PROCESSED,
    ),
)

CONTROLE_GOLD = TableSpec(
    "_controle_gold",
    "Watermark of the gold_incremental task (moves only after every table is written)",
    (
        _c("chave", "STRING", "What the watermark is about (key)"),
        _c("marca_dagua", "TIMESTAMP", "Largest _ingestao_em of silver.pagamentos processed"),
        _c("ultimo_mes_fechado", "STRING", "Last closed month already processed, yyyy-MM"),
        _c("atualizado_em", "TIMESTAMP", "When the watermark moved"),
    ),
)

PIPELINE_TABLES = (DIM_CLIENTE, DIM_PRODUTO, DIM_TEMPO, DIM_SAFRA, FCT_PAGAMENTOS)
PRODUCTS = (CARTEIRA_POR_SAFRA, INADIMPLENCIA_OVER90, PROVISAO_PERDA_ESPERADA)
TASK_TABLES = (
    FCT_CARTEIRA_MENSAL,
    PARAMETROS_RISCO,
    *PRODUCTS,
    RECONCILIACAO,
    CLIENTE_RESUMO,
    CONTROLE_GOLD,
)

# Merge keys of the tables the task writes month by month.
MONTHLY_KEYS: dict[str, tuple[str, ...]] = {
    "fct_carteira_mensal": ("contrato_id", "mes_referencia"),
    "carteira_por_safra": ("safra", "mes_referencia"),
    "inadimplencia_over90": ("mes_referencia", "produto", "segmento"),
    "provisao_perda_esperada": ("mes_referencia", "produto", "estagio_risco", "faixa_atraso"),
    "reconciliacao": ("cliente_id", "mes_referencia"),
}


# --- physical layout (stage 4, ADR 0009) -------------------------------------------------

# Liquid clustering keys of the tables gold_incremental writes, chosen by measurement
# (tools/perf/benchmark.py, docs/evidencias/etapa-4.md). A table not listed is small
# enough that one file holds it.
CLUSTER_BY: dict[str, tuple[str, ...]] = {
    # every consumption query filters the month; the product is the next filter
    "fct_carteira_mensal": ("mes_referencia", "sk_produto"),
}

# Explicit VACUUM and log retention (the Delta defaults, written down so nobody has to
# guess): files a MERGE replaced stay 7 days (time travel window), the log 30 days.
# Predictive optimization runs VACUUM on these managed tables by itself.
RETENTION: dict[str, str] = {
    "delta.deletedFileRetentionDuration": "interval 7 days",
    "delta.logRetentionDuration": "interval 30 days",
}
