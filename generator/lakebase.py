"""Lakebase (Databricks-managed Postgres) access for the generator.

Authentication follows the official pattern: the Databricks SDK generates a
short-lived OAuth token for the current identity (user or service principal) and
psycopg uses it as the password. No password is stored anywhere.
Docs: https://docs.databricks.com/aws/en/oltp/projects/authentication
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, fields
from datetime import date, timedelta

import psycopg
from psycopg import sql

from generator.simulate import (
    PRIMARY_KEYS,
    ROW_TYPES,
    TABLE_ORDER,
    DayBatch,
    SimConfig,
    SimState,
    generate_customers,
    rows_fingerprint,
    simulate_day,
    state_from_tables,
)

# Writes one monthly file: (path relative to the landing volume, CSV text).
FileWriter = Callable[[str, str], None]

TABLES: dict[str, str] = {
    "sim_relogio": """
        CREATE TABLE IF NOT EXISTS {schema}.sim_relogio (
            id              SMALLINT PRIMARY KEY CHECK (id = 1),
            seed            BIGINT NOT NULL,
            data_inicio     DATE NOT NULL,
            ultima_data     DATE NOT NULL,
            updated_at      TIMESTAMP NOT NULL
        )""",
    "clientes": """
        CREATE TABLE IF NOT EXISTS {schema}.clientes (
            cliente_id      INTEGER PRIMARY KEY,
            tipo_pessoa     CHAR(2) NOT NULL CHECK (tipo_pessoa IN ('PF', 'PJ')),
            cpf_cnpj        VARCHAR(18) NOT NULL,
            nome            TEXT NOT NULL,
            renda_mensal    NUMERIC(14, 2) NOT NULL,
            segmento        TEXT NOT NULL,
            agencia         CHAR(4) NOT NULL,
            data_cadastro   DATE NOT NULL,
            created_at      TIMESTAMP NOT NULL,
            updated_at      TIMESTAMP NOT NULL
        )""",
    "propostas": """
        CREATE TABLE IF NOT EXISTS {schema}.propostas (
            proposta_id           TEXT PRIMARY KEY,
            cliente_id            INTEGER NOT NULL REFERENCES {schema}.clientes (cliente_id),
            produto               TEXT NOT NULL,
            data_proposta         DATE NOT NULL,
            valor_solicitado      NUMERIC(14, 2) NOT NULL,
            prazo_meses           INTEGER NOT NULL,
            score_bureau          INTEGER NOT NULL,
            taxa_mensal           NUMERIC(8, 6) NOT NULL,
            valor_parcela         NUMERIC(14, 2) NOT NULL,
            comprometimento_renda NUMERIC(8, 4) NOT NULL,
            status                TEXT NOT NULL CHECK (status IN ('APROVADA', 'RECUSADA')),
            motivo_recusa         TEXT,
            created_at            TIMESTAMP NOT NULL,
            updated_at            TIMESTAMP NOT NULL
        )""",
    "contratos": """
        CREATE TABLE IF NOT EXISTS {schema}.contratos (
            contrato_id        TEXT PRIMARY KEY,
            proposta_id        TEXT NOT NULL REFERENCES {schema}.propostas (proposta_id),
            cliente_id         INTEGER NOT NULL REFERENCES {schema}.clientes (cliente_id),
            produto            TEXT NOT NULL,
            data_origem        DATE NOT NULL,
            safra              CHAR(7) NOT NULL,
            valor_contratado   NUMERIC(14, 2) NOT NULL,
            taxa_mensal        NUMERIC(8, 6) NOT NULL,
            prazo_meses        INTEGER NOT NULL,
            valor_parcela      NUMERIC(14, 2) NOT NULL,
            status             TEXT NOT NULL,
            contrato_origem_id TEXT,
            created_at         TIMESTAMP NOT NULL,
            updated_at         TIMESTAMP NOT NULL
        )""",
    "parcelas": """
        CREATE TABLE IF NOT EXISTS {schema}.parcelas (
            contrato_id        TEXT NOT NULL REFERENCES {schema}.contratos (contrato_id),
            numero_parcela     INTEGER NOT NULL,
            data_vencimento    DATE NOT NULL,
            valor_parcela      NUMERIC(14, 2) NOT NULL,
            valor_juros        NUMERIC(14, 2) NOT NULL,
            valor_amortizacao  NUMERIC(14, 2) NOT NULL,
            saldo_devedor      NUMERIC(14, 2) NOT NULL,
            status             TEXT NOT NULL,
            data_pagamento     DATE,
            created_at         TIMESTAMP NOT NULL,
            updated_at         TIMESTAMP NOT NULL,
            PRIMARY KEY (contrato_id, numero_parcela)
        )""",
    # No foreign key on purpose: rule 12 (stage 1) creates orphan payments.
    "pagamentos": """
        CREATE TABLE IF NOT EXISTS {schema}.pagamentos (
            pagamento_id    TEXT PRIMARY KEY,
            contrato_id     TEXT NOT NULL,
            numero_parcela  INTEGER NOT NULL,
            data_pagamento  DATE NOT NULL,
            valor_pago      NUMERIC(14, 2) NOT NULL,
            created_at      TIMESTAMP NOT NULL,
            updated_at      TIMESTAMP NOT NULL
        )""",
    "eventos_cobranca": """
        CREATE TABLE IF NOT EXISTS {schema}.eventos_cobranca (
            evento_id       TEXT PRIMARY KEY,
            contrato_id     TEXT NOT NULL,
            cliente_id      INTEGER NOT NULL,
            data_evento     DATE NOT NULL,
            canal           TEXT NOT NULL,
            anotacao        TEXT,
            created_at      TIMESTAMP NOT NULL,
            updated_at      TIMESTAMP NOT NULL
        )""",
}

# Indexes that keep the stage 1 watermark extraction cheap.
# index name -> DDL. Created only when missing: CREATE INDEX (even with IF NOT EXISTS)
# requires owning the table, and the CI role writes to tables another role may own.
INDEXES = {
    f"{t}_updated_at_idx": f"CREATE INDEX {t}_updated_at_idx ON {{schema}}.{t} (updated_at)"
    for t in ("clientes", "propostas", "contratos", "parcelas", "pagamentos", "eventos_cobranca")
}

# --- Connection ------------------------------------------------------------------


def connect(endpoint: str, database: str) -> psycopg.Connection:
    """Open a connection with a fresh OAuth token for whoever runs the code."""
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    host = w.postgres.get_endpoint(name=endpoint).status.hosts.host
    credential = w.postgres.generate_database_credential(endpoint=endpoint)
    user = w.current_user.me().user_name  # e-mail for users, application id for SPs
    return psycopg.connect(
        host=host,
        port=5432,
        dbname=database,
        user=user,
        password=credential.token,
        sslmode="require",
        connect_timeout=60,
        autocommit=True,  # each `with conn.transaction()` is a real transaction
    )


# --- DDL -------------------------------------------------------------------------


def _with_schema(statement: str, schema: str) -> sql.Composed:
    return sql.SQL(statement).format(schema=sql.Identifier(schema))


def create_schema(conn: psycopg.Connection, schema: str) -> None:
    """Idempotent DDL: running it twice changes nothing."""
    with conn.transaction():
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        for ddl in TABLES.values():
            conn.execute(_with_schema(ddl, schema))
        for name, ddl in INDEXES.items():
            exists = conn.execute(
                "SELECT to_regclass(%s) IS NOT NULL", (f'"{schema}"."{name}"',)
            ).fetchone()[0]
            if not exists:
                conn.execute(_with_schema(ddl, schema))


def drop_schema(conn: psycopg.Connection, schema: str) -> None:
    """Only used by tests on their own disposable schemas."""
    with conn.transaction():
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


# --- Writes ----------------------------------------------------------------------


def upsert(conn: psycopg.Connection, schema: str, table: str, rows: Sequence[object]) -> None:
    """INSERT ... ON CONFLICT DO UPDATE: rewriting the same day never duplicates rows."""
    if not rows:
        return
    cols = [f.name for f in fields(ROW_TYPES[table])]
    keys = PRIMARY_KEYS[table]
    statement = sql.SQL(
        "INSERT INTO {tbl} ({cols}) VALUES ({vals}) ON CONFLICT ({keys}) DO UPDATE SET {sets}"
    ).format(
        tbl=sql.Identifier(schema, table),
        cols=sql.SQL(", ").join(map(sql.Identifier, cols)),
        vals=sql.SQL(", ").join(sql.Placeholder() * len(cols)),
        keys=sql.SQL(", ").join(map(sql.Identifier, keys)),
        sets=sql.SQL(", ").join(
            sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in cols if c not in keys
        ),
    )
    with conn.cursor() as cur:
        cur.executemany(statement, [tuple(asdict(r).values()) for r in rows])


def write_batch(conn: psycopg.Connection, schema: str, batch: DayBatch) -> None:
    for table in TABLE_ORDER:  # foreign-key order
        upsert(conn, schema, table, getattr(batch, table))


# --- Reads -----------------------------------------------------------------------


# Rows that matter to rebuild the simulation state (see ``state_from_tables``).
_ACTIVE = "SELECT contrato_id FROM {schema}.contratos WHERE status = 'ATIVO'"
STATE_FILTERS = {
    "clientes": "",
    "contratos": "WHERE status = 'ATIVO'",
    "parcelas": f"WHERE contrato_id IN ({_ACTIVE})",
    "propostas": "WHERE proposta_id IN "
    "(SELECT proposta_id FROM {schema}.contratos WHERE status = 'ATIVO')",
}


def read_rows(conn: psycopg.Connection, schema: str, table: str, where: str = "") -> list[dict]:
    cols = [f.name for f in fields(ROW_TYPES[table])]
    query = sql.SQL("SELECT {cols} FROM {tbl} " + where).format(
        cols=sql.SQL(", ").join(map(sql.Identifier, cols)),
        tbl=sql.Identifier(schema, table),
        schema=sql.Identifier(schema),
    )
    with conn.cursor() as cur:
        cur.execute(query)
        rows = [dict(zip(cols, rec, strict=True)) for rec in cur.fetchall()]
    if table == "clientes":  # CHAR(2) comes back padded
        for r in rows:
            r["tipo_pessoa"] = r["tipo_pessoa"].strip()
    return rows


def load_state(conn: psycopg.Connection, schema: str, config: SimConfig) -> SimState:
    """Customers, active contracts and their installments, as stored right now."""
    tables = {t: read_rows(conn, schema, t, where) for t, where in STATE_FILTERS.items()}
    return state_from_tables(config, tables)


def fingerprint(conn: psycopg.Connection, schema: str) -> dict[str, dict[str, object]]:
    """Row count and order-independent hash of every generated table."""
    result = {}
    for table in TABLE_ORDER:
        rows = read_rows(conn, schema, table)
        result[table] = {"rows": len(rows), "sha256": rows_fingerprint(rows)}
    return result


# --- Simulated clock -------------------------------------------------------------


def read_clock(conn: psycopg.Connection, schema: str) -> tuple[int, date, date] | None:
    query = sql.SQL("SELECT seed, data_inicio, ultima_data FROM {} WHERE id = 1").format(
        sql.Identifier(schema, "sim_relogio")
    )
    row = conn.execute(query).fetchone()
    return None if row is None else (row[0], row[1], row[2])


def _save_clock(conn: psycopg.Connection, schema: str, config: SimConfig, last: date) -> None:
    statement = sql.SQL(
        "INSERT INTO {} (id, seed, data_inicio, ultima_data, updated_at) "
        "VALUES (1, %s, %s, %s, now()) "
        "ON CONFLICT (id) DO UPDATE SET ultima_data = EXCLUDED.ultima_data, "
        "updated_at = EXCLUDED.updated_at"
    ).format(sql.Identifier(schema, "sim_relogio"))
    conn.execute(statement, (config.seed, config.start_date, last))


def initialize(conn: psycopg.Connection, schema: str, config: SimConfig) -> None:
    """First run: load the customer base and set the clock to the day before the start."""
    with conn.transaction():
        upsert(conn, schema, "clientes", generate_customers(config))
        _save_clock(conn, schema, config, config.start_date - timedelta(days=1))


def run(
    conn: psycopg.Connection,
    schema: str,
    config: SimConfig,
    n_days: int,
    write_file: FileWriter | None = None,
) -> list[date]:
    """Advance the simulated clock ``n_days`` days, one transaction per day.

    If a run dies in the middle of a day, that day's transaction is rolled back and
    the clock is not moved, so the next run simulates the same day again. Monthly
    files are written *before* the day commits; rewriting them on a retry produces
    the same bytes, because the simulation is deterministic.
    """
    clock = read_clock(conn, schema)
    if clock is None:
        initialize(conn, schema, config)
        clock = read_clock(conn, schema)
    seed, start, last = clock
    if seed != config.seed or start != config.start_date:
        raise ValueError(
            f"schema {schema} was generated with seed={seed}, start={start}; "
            f"refusing to continue with seed={config.seed}, start={config.start_date}"
        )
    state = load_state(conn, schema, config)
    done = []
    for _ in range(n_days):
        day = last + timedelta(days=1)
        batch = simulate_day(config, day, state)
        if batch.arquivos and write_file is None:
            raise ValueError(f"{day} closes a month: a landing path for the files is required")
        for path, content in batch.arquivos.items():
            write_file(path, content)
        with conn.transaction():
            write_batch(conn, schema, batch)
            _save_clock(conn, schema, config, day)
        done.append(day)
        last = day
    return done


def counts(conn: psycopg.Connection, schema: str, tables: Iterable[str] = TABLE_ORDER) -> dict:
    out = {}
    for t in tables:
        q = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(schema, t))
        out[t] = conn.execute(q).fetchone()[0]
    return out
