"""Pure DataFrame functions of the Gold layer (star schema, products, reconciliation).

Shared by the pipeline (``pipelines/gold.py``) and the ``gold_incremental`` task, and
tested on real Spark through Databricks Connect (``tests/unit/test_gold_transforms.py``).
Only native Spark functions: no Python UDF, nothing collected to the driver.

The central rule, used by the fact, the vintage product and the reconciliation, is
**"open at the month end"**: an installment of contract *c* counts in the balance of the
month ending on day *M* when

1. *c* was originated on or before *M*;
2. *c* was not renegotiated on or before *M* (rule 8 moves the balance to the new
   contract, whose ``contrato_origem_id`` points back to *c*);
3. no payment with ``data_pagamento <= M`` exists for the installment.

Condition 3 uses the payment **date**, not the day it reached the core, so a payment
posted after the month close (rule 12) changes the past month once it arrives. That is
why the task reprocesses ``mes_reprocessar``.
"""

from __future__ import annotations

import calendar
from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812

from credit_lakehouse.gold.catalog import UNKNOWN_KEY, delinquency_band_sql, risk_stage_sql
from credit_lakehouse.silver.schemas import TableSpec

MONEY = "DECIMAL(18,2)"

# generator/dirt.py: a payment made in the last 3 days of a month is posted at most
# 5 days after the month end. Within this window a positive difference against the SCR
# is the known rule "payment posted after the close, not yet in the core".
LATE_POSTING_MAX_DAYS_AFTER_CLOSE = 5

MONTH_NAMES = (
    "janeiro", "fevereiro", "março", "abril", "maio", "junho",
    "julho", "agosto", "setembro", "outubro", "novembro", "dezembro",
)  # fmt: skip


# --- calendar helpers (pure Python) ------------------------------------------------------


def month_end(d: date) -> date:
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def month_ends_between(first: date, cutoff: date) -> list[date]:
    """Every month end from the month of ``first`` whose last day is <= ``cutoff``."""
    out = []
    current = month_end(first)
    while current <= cutoff:
        out.append(current)
        nxt = date(current.year + current.month // 12, current.month % 12 + 1, 1)
        current = month_end(nxt)
    return out


def month_label(d: date) -> str:
    return f"{d:%Y-%m}"


# --- keys ----------------------------------------------------------------------------------


def date_key(col: Column) -> Column:
    """DATE -> yyyymmdd as INT (dim_tempo surrogate key)."""
    return F.date_format(col, "yyyyMMdd").cast("int")


def vintage_key(safra: Column) -> Column:
    """'2024-01' -> 202401 as INT (dim_safra surrogate key); -1 when missing."""
    return F.coalesce(F.regexp_replace(safra, "-", "").cast("int"), F.lit(UNKNOWN_KEY))


def customer_version_key(cliente_id: Column, valid_from: Column) -> Column:
    """Surrogate key of one customer version: stable hash of (id, start of validity)."""
    return F.xxhash64(cliente_id, valid_from)


def unknown_row(spark, spec: TableSpec, values: dict[str, object]) -> DataFrame:
    """One-row DataFrame with ``spec``'s columns: ``values`` where given, null elsewhere."""
    return spark.range(1).select(
        *[F.lit(values.get(c.name)).cast(c.type).alias(c.name) for c in spec.columns]
    )


# --- point-in-time join with the SCD type 2 dimension ----------------------------------------


def with_customer_version(
    df: DataFrame, dim_cliente: DataFrame, on_date: str, attributes: tuple[str, ...] = ()
) -> DataFrame:
    """Add ``sk_cliente``: the version of ``cliente_id`` valid at the end of ``on_date``.

    A version is valid on day D when it started before D + 1 day and ended (exclusive)
    after it. A row without a matching version gets the unknown member (-1).
    ``attributes`` are dimension columns copied as they were in that version (null
    when no version matches).
    """
    dim = dim_cliente.where(F.col("sk_cliente") != UNKNOWN_KEY).select(
        F.col("cliente_id").alias("_dim_cliente_id"),
        F.col("sk_cliente").alias("_sk"),
        "valido_de",
        "valido_ate",
        *attributes,
    )
    day_after = F.date_add(F.col(on_date), 1).cast("timestamp")
    cond = (
        (F.col("cliente_id") == F.col("_dim_cliente_id"))
        & (F.col("valido_de") < day_after)
        & (F.col("valido_ate").isNull() | (F.col("valido_ate") >= day_after))
    )
    return (
        df.join(dim, cond, "left")
        .withColumn("sk_cliente", F.coalesce(F.col("_sk"), F.lit(UNKNOWN_KEY).cast("bigint")))
        .drop("_dim_cliente_id", "_sk", "valido_de", "valido_ate")
    )


# --- dimensions --------------------------------------------------------------------------------


def calendar_days(contratos: DataFrame, parcelas: DataFrame) -> DataFrame:
    """One row per day, from Jan 1 of the first origination to Dec 31 of the last due date."""
    first = contratos.agg(F.min("data_origem").alias("a"))
    last = parcelas.agg(F.max("data_vencimento").alias("b"))
    days = first.crossJoin(last).select(
        F.explode(
            F.sequence(
                F.trunc("a", "year"),
                F.make_date(F.year(F.greatest("a", "b")), F.lit(12), F.lit(31)),
            )
        ).alias("data")
    )
    names = F.array(*[F.lit(n) for n in MONTH_NAMES])
    return days.select(
        date_key(F.col("data")).alias("sk_tempo"),
        "data",
        F.year("data").alias("ano"),
        F.quarter("data").alias("trimestre"),
        F.month("data").alias("mes"),
        F.element_at(names, F.month("data")).alias("nome_mes"),
        F.date_format("data", "yyyy-MM").alias("ano_mes"),
        F.dayofmonth("data").alias("dia"),
        F.dayofweek("data").alias("dia_semana"),
        (F.last_day("data") == F.col("data")).alias("fim_de_mes"),
    )


def vintages(contratos: DataFrame) -> DataFrame:
    start = F.to_date(F.concat(F.col("safra"), F.lit("-01")))
    return (
        contratos.select("safra")
        .where(F.col("safra").isNotNull())
        .distinct()
        .select(
            vintage_key(F.col("safra")).alias("sk_safra"),
            "safra",
            F.year(start).alias("ano"),
            F.quarter(start).alias("trimestre"),
            F.month(start).alias("mes"),
            start.alias("data_inicio"),
        )
    )


def customer_versions(historico: DataFrame) -> DataFrame:
    """silver.clientes_historico (AUTO CDC SCD 2) -> dim_cliente rows with surrogate keys.

    The history only starts when the pipeline first sees a customer. A customer who
    changed before that first load has a first version starting at the change, and the
    months before it would find no version. As usual in Kimball, the **first** version
    of each customer is valid from the registration date (``data_cadastro``). The
    surrogate key still hashes the original ``__START_AT``, so it never changes.
    """
    first = F.row_number().over(Window.partitionBy("cliente_id").orderBy("__START_AT")) == 1
    registered = F.col("data_cadastro").cast("timestamp")
    valid_from = F.when(
        first & registered.isNotNull(), F.least(F.col("__START_AT"), registered)
    ).otherwise(F.col("__START_AT"))
    return historico.select(
        customer_version_key(F.col("cliente_id"), F.col("__START_AT")).alias("sk_cliente"),
        "cliente_id",
        "tipo_pessoa",
        "cpf_cnpj",
        "nome",
        "renda_mensal",
        "segmento",
        "agencia",
        "data_cadastro",
        valid_from.alias("valido_de"),
        F.col("__END_AT").alias("valido_ate"),
        F.col("__END_AT").isNull().alias("versao_atual"),
    )


def payments_fact(
    pagamentos: DataFrame,
    contratos: DataFrame,
    parcelas: DataFrame,
    dim_cliente: DataFrame,
    dim_produto: DataFrame,
) -> DataFrame:
    c = contratos.select("contrato_id", "cliente_id", "produto", "safra")
    p = parcelas.select("contrato_id", "numero_parcela", "data_vencimento")
    prod = dim_produto.select("produto", "sk_produto")
    df = (
        pagamentos.join(c, "contrato_id", "left")
        .join(p, ["contrato_id", "numero_parcela"], "left")
        .join(prod, "produto", "left")
    )
    df = with_customer_version(df, dim_cliente, "data_pagamento")
    return df.select(
        "pagamento_id",
        "contrato_id",
        "numero_parcela",
        "sk_cliente",
        F.coalesce("sk_produto", F.lit(UNKNOWN_KEY)).alias("sk_produto"),
        vintage_key(F.col("safra")).alias("sk_safra"),
        date_key(F.col("data_pagamento")).alias("sk_tempo"),
        "data_pagamento",
        "data_vencimento",
        F.col("valor_pago").cast(MONEY).alias("valor_pago"),
        F.datediff("data_pagamento", "data_vencimento").alias("dias_atraso_pagamento"),
        "chegou_apos_fechamento",
    )


# --- the monthly portfolio fact ------------------------------------------------------------


def months_frame(spark, month_ends: list[date]) -> DataFrame:
    rows = [(d,) for d in month_ends]
    return spark.createDataFrame(rows, "data_referencia DATE")


def open_installments(
    contratos: DataFrame, parcelas: DataFrame, pagamentos: DataFrame, months: DataFrame
) -> DataFrame:
    """Every (contract, month end, installment) open at that month end (module docstring)."""
    paid = pagamentos.groupBy("contrato_id", "numero_parcela").agg(
        F.min("data_pagamento").alias("pago_em")
    )
    renegotiated = (
        contratos.where(F.col("contrato_origem_id").isNotNull())
        .groupBy(F.col("contrato_origem_id").alias("contrato_id"))
        .agg(F.min("data_origem").alias("renegociado_em"))
    )
    c = contratos.select("contrato_id", "cliente_id", "produto", "safra", "data_origem").join(
        renegotiated, "contrato_id", "left"
    )
    p = parcelas.select(
        "contrato_id", "numero_parcela", "data_vencimento", "valor_amortizacao"
    ).join(paid, ["contrato_id", "numero_parcela"], "left")
    m = F.col("data_referencia")
    return (
        c.join(months, F.col("data_origem") <= m)
        .where(F.col("renegociado_em").isNull() | (F.col("renegociado_em") > m))
        .join(p, "contrato_id")
        .where(F.col("pago_em").isNull() | (F.col("pago_em") > m))
    )


def contract_month_balances(open_rows: DataFrame) -> DataFrame:
    """Aggregate the open installments into one row per contract and month end."""
    overdue = F.col("data_vencimento") < F.col("data_referencia")
    amount = F.col("valor_amortizacao")
    agg = open_rows.groupBy("contrato_id", "cliente_id", "produto", "safra", "data_referencia").agg(
        F.sum(amount).cast(MONEY).alias("saldo_devedor"),
        F.coalesce(F.sum(F.when(overdue, amount)), F.lit(0)).cast(MONEY).alias("saldo_vencido"),
        F.min(F.when(overdue, F.col("data_vencimento"))).alias("_mais_antiga_vencida"),
        F.count_if(overdue).cast("int").alias("qtd_parcelas_atraso"),
    )
    days = F.coalesce(F.datediff("data_referencia", "_mais_antiga_vencida"), F.lit(0))
    vintage_start = F.to_date(F.concat(F.col("safra"), F.lit("-01")))
    return (
        agg.withColumn("dias_atraso", days.cast("int"))
        .withColumn("faixa_atraso", F.expr(delinquency_band_sql("dias_atraso")))
        .withColumn("estagio_risco", F.expr(risk_stage_sql("dias_atraso")))
        .withColumn(
            "meses_desde_origem",
            F.months_between(F.trunc("data_referencia", "month"), vintage_start).cast("int"),
        )
        .withColumn("mes_referencia", F.date_format("data_referencia", "yyyy-MM"))
        .drop("_mais_antiga_vencida")
        .where(F.col("saldo_devedor") > 0)
    )


def portfolio_fact(
    balances: DataFrame, dim_cliente: DataFrame, dim_produto: DataFrame
) -> DataFrame:
    """Add the surrogate keys to the balances (customer version valid at the month end).

    It also keeps the customer's ``segmento`` in that version: the periodic snapshot
    records the segment of the reference date, so the questions by segment do not
    join millions of fact rows with the SCD 2 dimension at every query (stage 4,
    ADR 0009: -73% task time on the slowest benchmark query).
    """
    df = balances.join(dim_produto.select("produto", "sk_produto"), "produto", "left")
    df = with_customer_version(df, dim_cliente, "data_referencia", attributes=("segmento",))
    return df.select(
        "contrato_id",
        "mes_referencia",
        "data_referencia",
        date_key(F.col("data_referencia")).alias("sk_tempo"),
        "sk_cliente",
        F.coalesce("sk_produto", F.lit(UNKNOWN_KEY)).alias("sk_produto"),
        vintage_key(F.col("safra")).alias("sk_safra"),
        "cliente_id",
        F.coalesce("segmento", F.lit("DESCONHECIDO")).alias("segmento"),
        "saldo_devedor",
        "saldo_vencido",
        "dias_atraso",
        "qtd_parcelas_atraso",
        "faixa_atraso",
        "estagio_risco",
        "meses_desde_origem",
    )


# --- data products ---------------------------------------------------------------------------


def _over90(col: str = "saldo_devedor") -> Column:
    return F.when(F.col("dias_atraso") > 90, F.col(col))


def _pct(part: Column, whole: Column) -> Column:
    return (
        F.when(whole > 0, F.round(part / whole * 100, 4)).otherwise(F.lit(0)).cast("DECIMAL(9,4)")
    )


def vintage_product(fact: DataFrame, dim_safra: DataFrame) -> DataFrame:
    df = fact.join(dim_safra.select("sk_safra", "safra"), "sk_safra", "left")
    agg = df.groupBy(F.coalesce("safra", F.lit("DESCONHECIDA")).alias("safra"), "mes_referencia")
    out = agg.agg(
        F.max("meses_desde_origem").alias("meses_desde_origem"),
        F.count("*").alias("qtd_contratos"),
        F.sum("saldo_devedor").cast(MONEY).alias("saldo_devedor"),
        F.sum("saldo_vencido").cast(MONEY).alias("saldo_vencido"),
        F.coalesce(F.sum(_over90()), F.lit(0)).cast(MONEY).alias("saldo_over90"),
    )
    return out.withColumn("pct_over90", _pct(F.col("saldo_over90"), F.col("saldo_devedor")))


def over90_product(fact: DataFrame, dim_produto: DataFrame) -> DataFrame:
    """By month, product and segment; the segment comes from the fact (reference date)."""
    df = fact.join(dim_produto.select("sk_produto", "produto"), "sk_produto", "left")
    agg = df.groupBy(
        "mes_referencia",
        F.coalesce("produto", F.lit("DESCONHECIDO")).alias("produto"),
        F.coalesce("segmento", F.lit("DESCONHECIDO")).alias("segmento"),
    )
    out = agg.agg(
        F.count("*").alias("qtd_contratos"),
        F.count_if(F.col("dias_atraso") > 90).alias("qtd_contratos_over90"),
        F.sum("saldo_devedor").cast(MONEY).alias("saldo_devedor"),
        F.coalesce(F.sum(_over90()), F.lit(0)).cast(MONEY).alias("saldo_over90"),
    )
    return out.withColumn("pct_over90", _pct(F.col("saldo_over90"), F.col("saldo_devedor")))


def expected_loss_product(
    fact: DataFrame, dim_produto: DataFrame, parametros: DataFrame
) -> DataFrame:
    """PD x LGD x EAD per group. EAD = outstanding principal (didactic, see the guide)."""
    params = parametros.select("faixa_atraso", "pd", "lgd")
    df = fact.join(dim_produto.select("sk_produto", "produto"), "sk_produto", "left").join(
        params, "faixa_atraso", "left"
    )
    agg = df.groupBy(
        "mes_referencia",
        F.coalesce("produto", F.lit("DESCONHECIDO")).alias("produto"),
        "estagio_risco",
        "faixa_atraso",
        "pd",
        "lgd",
    )
    out = agg.agg(
        F.count("*").alias("qtd_contratos"),
        F.sum("saldo_devedor").cast(MONEY).alias("ead"),
    )
    loss = F.round(F.col("ead") * F.col("pd") * F.col("lgd"), 2).cast(MONEY)
    return out.withColumn("perda_esperada", loss)


def mask_document(col: Column) -> Column:
    """Only the last two digits, like governanca.mascara_cpf_cnpj.

    Masked here and not only by Unity Catalog: the row leaves for Postgres, where the
    column masks of Unity Catalog do not apply, and a job run by someone in
    ``engenharia`` reads the document in clear. Masking a masked value changes nothing.
    """
    hidden = F.greatest(F.length(col) - 2, F.lit(0))
    return F.concat(F.expr("repeat('*', 20)").substr(F.lit(1), hidden), F.right(col, F.lit(2)))


def customer_summary(
    dim_cliente: DataFrame, fact: DataFrame, parametros: DataFrame, month: str | None
) -> DataFrame:
    """Every customer with the position at ``month`` (zeros without open contracts).

    Full outer join: a contract whose customer is missing from the dimension still
    counts, so the totals always equal the fact's.
    """
    customers = dim_cliente.where(
        F.col("versao_atual") & (F.col("sk_cliente") != UNKNOWN_KEY)
    ).select(
        "cliente_id",
        "nome",
        mask_document(F.col("cpf_cnpj")).alias("cpf_cnpj_mascarado"),
        "tipo_pessoa",
        "segmento",
        "agencia",
    )
    loss = F.col("saldo_devedor") * F.col("pd") * F.col("lgd")
    position = (
        fact.where(F.col("mes_referencia") == F.lit(month))
        .join(parametros.select("faixa_atraso", "pd", "lgd"), "faixa_atraso", "left")
        .groupBy("cliente_id")
        .agg(
            F.count("*").alias("qtd_contratos"),
            F.count(_over90()).alias("qtd_contratos_over90"),
            F.sum("saldo_devedor").alias("saldo_devedor"),
            F.sum("saldo_vencido").alias("saldo_vencido"),
            F.sum(_over90()).alias("saldo_over90"),
            F.max("dias_atraso").alias("dias_atraso"),
            F.max("estagio_risco").alias("estagio_risco"),
            F.sum(loss).alias("perda_esperada"),
        )
    )
    zeros = [
        "qtd_contratos",
        "qtd_contratos_over90",
        "saldo_devedor",
        "saldo_vencido",
        "saldo_over90",
        "dias_atraso",
        "perda_esperada",
    ]
    return (
        customers.join(position, "cliente_id", "full")
        .fillna(0, subset=zeros)
        .withColumn("mes_referencia", F.lit(month).cast("STRING"))
    )


# --- reconciliation ------------------------------------------------------------------------


def reconciliation(
    fact: DataFrame,
    scr: DataFrame,
    bureau: DataFrame,
    scr_quarantine: DataFrame,
    bureau_quarantine: DataFrame,
    months: list[str],
    cutoff: date,
) -> DataFrame:
    """Gold balance vs SCR (balance, overdue, days late) and bureau (restriction).

    Status per customer and month:
    - FECHADO: everything matches;
    - EXPLICADO: a difference with a known reason in ``motivo``;
    - DIVERGENTE: a difference with no known reason (the quality tests fail on it).
    """
    in_months = F.col("mes_referencia").isin(months)
    gold = (
        fact.where(in_months)
        .groupBy("cliente_id", "mes_referencia")
        .agg(
            F.sum("saldo_devedor").alias("saldo_gold"),
            F.sum("saldo_vencido").alias("vencido_gold"),
            F.max("dias_atraso").alias("dias_atraso_gold"),
        )
    )
    s = scr.where(in_months).select(
        F.col("cliente_id").cast("int").alias("cliente_id"),
        "mes_referencia",
        F.col("carteira_instituicao").alias("saldo_scr"),
        F.col("vencido_instituicao").alias("vencido_scr"),
        F.col("dias_atraso_max").alias("dias_atraso_scr"),
        F.lit(True).alias("_no_scr"),
    )
    b = bureau.where(in_months).select(
        F.col("cliente_id").cast("int").alias("cliente_id"),
        "mes_referencia",
        F.col("possui_restricao").alias("restricao_bureau"),
    )

    def flagged(q: DataFrame, name: str) -> DataFrame:
        return (
            q.where(in_months)
            .select(F.col("cliente_id").cast("int").alias("cliente_id"), "mes_referencia")
            .distinct()
            .withColumn(name, F.lit(True))
        )

    keys = ["cliente_id", "mes_referencia"]
    df = (
        gold.join(s, keys, "full")
        .join(b, keys, "left")
        .join(flagged(scr_quarantine, "_scr_quarentena"), keys, "left")
        .join(flagged(bureau_quarantine, "_bureau_quarentena"), keys, "left")
    )
    zero = F.lit(0).cast(MONEY)
    df = (
        df.withColumn("saldo_gold", F.coalesce("saldo_gold", zero).cast(MONEY))
        .withColumn("vencido_gold", F.coalesce("vencido_gold", zero).cast(MONEY))
        .withColumn("dias_atraso_gold", F.coalesce("dias_atraso_gold", F.lit(0)).cast("int"))
        .withColumn("diferenca_saldo", (F.col("saldo_gold") - F.coalesce("saldo_scr", zero)))
    )
    portfolio_ok = (
        (F.col("saldo_gold") == F.col("saldo_scr"))
        & (F.col("vencido_gold") == F.col("vencido_scr"))
        & (F.col("dias_atraso_gold") == F.col("dias_atraso_scr"))
    )
    bureau_ok = (F.col("dias_atraso_gold") > 90) == F.col("restricao_bureau")
    month_end_date = F.last_day(F.to_date(F.concat("mes_referencia", F.lit("-01"))))
    days_after_close = F.datediff(F.lit(cutoff), month_end_date)
    pending_posting = (F.col("diferenca_saldo") > 0) & (
        days_after_close <= LATE_POSTING_MAX_DAYS_AFTER_CLOSE
    )
    scr_missing = F.col("_no_scr").isNull()
    bureau_missing = F.col("restricao_bureau").isNull()

    motivo = (
        F.when(scr_missing & F.col("_scr_quarentena"), F.lit("SCR_EM_QUARENTENA"))
        .when(scr_missing, F.lit(None))
        .when(portfolio_ok & bureau_ok, F.lit(None))
        .when(
            portfolio_ok & bureau_missing & F.col("_bureau_quarentena"),
            F.lit("BUREAU_EM_QUARENTENA"),
        )
        .when(pending_posting, F.lit("PAGAMENTO_APOS_FECHAMENTO_PENDENTE"))
    )
    status = (
        F.when(~scr_missing & portfolio_ok & bureau_ok, F.lit("FECHADO"))
        .when(F.col("motivo").isNotNull(), F.lit("EXPLICADO"))
        .otherwise(F.lit("DIVERGENTE"))
    )
    df = df.withColumn("motivo", motivo.cast("string")).withColumn("status", status)
    return df.select(
        "cliente_id",
        "mes_referencia",
        "saldo_gold",
        F.col("saldo_scr").cast(MONEY).alias("saldo_scr"),
        F.col("diferenca_saldo").cast(MONEY).alias("diferenca_saldo"),
        "vencido_gold",
        F.col("vencido_scr").cast(MONEY).alias("vencido_scr"),
        "dias_atraso_gold",
        F.col("dias_atraso_scr").cast("int").alias("dias_atraso_scr"),
        "restricao_bureau",
        "status",
        "motivo",
    )
