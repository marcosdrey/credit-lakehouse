"""Stage 4 benchmark: typical Gold queries, measured on the SQL warehouse.

Three steps, each one idempotent:

    # 1. copy the Gold of a schema (the sandbox, filled by the real generator) into a
    #    bench schema, scaled N times, with the same file layout as the source
    uv run python tools/perf/benchmark.py build --source tmp_sbx_local_silver --scale 40

    # 2. run every query (result cache off, 3 runs, median) and record the metrics
    uv run python tools/perf/benchmark.py measure --label antes

    # 3. change the layout of the bench fact (one change at a time), then measure again
    uv run python tools/perf/benchmark.py layout --label cluster_mes_produto \
        --cluster-by mes_referencia,sk_produto --optimize
    uv run python tools/perf/benchmark.py measure --label cluster_mes_produto

Why a scale factor: a Lakebase branch holds 512 MB (shared by the dev core and the
sandboxes), which caps the generator at a few thousand customers. Scaling copies every
customer N times with shifted keys (TPC style), so the distributions (products,
delinquency, vintages, skew) stay those of the generator, only the row count grows.

Metrics come from the Query History API (``include_metrics``), looked up by the
statement id: total time, bytes and files read, files pruned, spill and shuffle bytes.
Results go to ``docs/evidencias/etapa-4-desempenho.json``, which the acceptance test
reads (tests/acceptance/test_etapa_4.py).

Docs: https://docs.databricks.com/api/workspace/queryhistory
      https://docs.databricks.com/aws/en/sql/language-manual/parameters/use_cached_result
      https://docs.databricks.com/aws/en/tables/clustering
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs" / "evidencias" / "etapa-4-desempenho.json"
CATALOG = "credit_dev"
BENCH = "tmp_bench"
RUNS = 5
# Keys of the scaled copies: customer k of copy r becomes k + r * SHIFT.
SHIFT = 1_000_000
# sk_cliente is a 64-bit hash (negative half the time): copies get a new hash of
# (key, copy); copy 0 and the unknown member (-1) keep theirs.
SK_EXPR = (
    "CASE WHEN sk_cliente = -1 OR copia = 0 THEN sk_cliente ELSE xxhash64(sk_cliente, copia) END"
)

# Typical consumption queries over the Gold star (placeholders: {s} = bench schema,
# {nonce} = a new number per run, so the result cache never answers; see measure).
QUERIES: dict[str, str] = {
    "q1_carteira_safra_mes": """
        SELECT s.safra, f.mes_referencia, count(*) AS contratos, sum(f.saldo_devedor) AS saldo
        FROM {s}.fct_carteira_mensal f JOIN {s}.dim_safra s ON f.sk_safra = s.sk_safra
        WHERE f.mes_referencia BETWEEN '{m_ini}' AND '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
    "q2_inadimplencia_produto_segmento": """
        SELECT p.produto, c.segmento,
               sum(CASE WHEN f.dias_atraso > 90 THEN f.saldo_devedor ELSE 0 END)
                 / sum(f.saldo_devedor) * 100 AS pct_over90
        FROM {s}.fct_carteira_mensal f
        JOIN {s}.dim_produto p ON f.sk_produto = p.sk_produto
        JOIN {s}.dim_cliente c ON f.sk_cliente = c.sk_cliente
        WHERE f.mes_referencia = '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
    "q3_historico_cliente": """
        SELECT f.mes_referencia, f.contrato_id, f.saldo_devedor, f.dias_atraso,
               f.estagio_risco
        FROM {s}.fct_carteira_mensal f
        WHERE f.cliente_id = {cliente} AND f.saldo_devedor > -{nonce}
        ORDER BY 1, 2""",
    "q4_provisao_estagio": """
        SELECT f.mes_referencia, f.estagio_risco,
               sum(f.saldo_devedor * r.pd * r.lgd) AS provisao
        FROM {s}.fct_carteira_mensal f
        JOIN {s}.parametros_risco r ON f.faixa_atraso = r.faixa_atraso
        WHERE f.mes_referencia >= '{m_tri}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
    "q5_evolucao_produto": """
        SELECT f.mes_referencia, sum(f.saldo_devedor) AS saldo, avg(f.dias_atraso) AS atraso
        FROM {s}.fct_carteira_mensal f
        WHERE f.sk_produto = 4 AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
}

# The same question as q2 once the fact carries the segment of the reference date
# (stage 4, ADR 0009): measure() uses it when the bench fact has the column.
Q2_SNAPSHOT = """
        SELECT p.produto, f.segmento,
               sum(CASE WHEN f.dias_atraso > 90 THEN f.saldo_devedor ELSE 0 END)
                 / sum(f.saldo_devedor) * 100 AS pct_over90
        FROM {s}.fct_carteira_mensal f
        JOIN {s}.dim_produto p ON f.sk_produto = p.sk_produto
        WHERE f.mes_referencia = '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL"""

# Diagnosis queries: measured only when named with --only, never in the baseline.
DIAGNOSIS: dict[str, str] = {
    # Diagnosis only (not part of the baseline): q2 with the customer dimension
    # broadcast instead of the shuffled hash join the optimizer picks.
    "q2b_inadimplencia_broadcast": """
        SELECT /*+ BROADCAST(c) */ p.produto, c.segmento,
               sum(CASE WHEN f.dias_atraso > 90 THEN f.saldo_devedor ELSE 0 END)
                 / sum(f.saldo_devedor) * 100 AS pct_over90
        FROM {s}.fct_carteira_mensal f
        JOIN {s}.dim_produto p ON f.sk_produto = p.sk_produto
        JOIN {s}.dim_cliente c ON f.sk_cliente = c.sk_cliente
        WHERE f.mes_referencia = '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
    # Diagnosis: q2 when the fact carries the segment at the reference date (no join
    # with the SCD 2 dimension at query time).
    "q2d_inadimplencia_segmento_no_fato": """
        SELECT p.produto, f.segmento,
               sum(CASE WHEN f.dias_atraso > 90 THEN f.saldo_devedor ELSE 0 END)
                 / sum(f.saldo_devedor) * 100 AS pct_over90
        FROM {s}.fct_carteira_mensal_seg f
        JOIN {s}.dim_produto p ON f.sk_produto = p.sk_produto
        WHERE f.mes_referencia = '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
    # Diagnosis only: q2 without the customer dimension (how much the join costs).
    "q2c_inadimplencia_sem_cliente": """
        SELECT p.produto,
               sum(CASE WHEN f.dias_atraso > 90 THEN f.saldo_devedor ELSE 0 END)
                 / sum(f.saldo_devedor) * 100 AS pct_over90
        FROM {s}.fct_carteira_mensal f
        JOIN {s}.dim_produto p ON f.sk_produto = p.sk_produto
        WHERE f.mes_referencia = '{m_fim}' AND f.saldo_devedor > -{nonce}
        GROUP BY ALL ORDER BY ALL""",
}

METRICS = (
    "total_time_ms",
    "execution_time_ms",
    "read_bytes",
    "read_files_count",
    "pruned_files_count",
    "pruned_bytes",
    "rows_read_count",
    "spill_to_disk_bytes",
    "network_sent_bytes",
    "task_total_time_ms",
    "photon_total_time_ms",
    "read_cache_bytes",
    "read_remote_bytes",
)


# --- SQL warehouse helpers -----------------------------------------------------------------


def client():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def warehouse_id(w) -> str:
    return next(iter(w.warehouses.list())).id


def execute(w, wh: str, statement: str):
    """Run one statement in its own session; returns (statement_id, rows)."""
    from databricks.sdk.service.sql import StatementState

    resp = w.statement_execution.execute_statement(
        warehouse_id=wh, statement=statement, wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{statement[:200]!r}: {resp.status.error.message}")
    rows = resp.result.data_array or [] if resp.result else []
    return resp.statement_id, rows


def sql(w, wh: str, statement: str) -> list[list]:
    return execute(w, wh, statement)[1]


def query_metrics(w, statement_id: str, timeout_s: int = 120) -> dict:
    """Metrics of one finished statement from the Query History API."""
    from databricks.sdk.service.sql import QueryFilter

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        found = list(
            w.query_history.list(
                filter_by=QueryFilter(statement_ids=[statement_id]),
                include_metrics=True,
                max_results=1,
            ).res
            or []
        )
        # The metrics fill in over a few seconds: total_time_ms first, the I/O later.
        m = found[0].metrics if found else None
        if m and m.read_files_count is not None and m.execution_time_ms is not None:
            out = {k: getattr(m, k, None) for k in METRICS}
            out["result_from_cache"] = m.result_from_cache
            return out
        time.sleep(5)
    raise TimeoutError(f"no metrics for statement {statement_id}")


def table_detail(w, wh: str, table: str) -> dict:
    rows = sql(w, wh, f"DESCRIBE DETAIL {table}")
    cols = [
        "format", "id", "name", "description", "location", "createdAt", "lastModified",
        "partitionColumns", "clusteringColumns", "numFiles", "sizeInBytes",
    ]  # fmt: skip
    detail = dict(zip(cols, rows[0], strict=False)) if rows else {}
    return {
        "numFiles": int(detail.get("numFiles") or 0),
        "sizeInBytes": int(detail.get("sizeInBytes") or 0),
        "clusteringColumns": detail.get("clusteringColumns"),
    }


# --- steps ---------------------------------------------------------------------------------


def build(w, wh: str, source: str, scale: int, optimize: bool = False) -> dict:
    """Bench copy of the Gold star, ``scale`` copies of every customer, month by month."""
    s, b = f"`{CATALOG}`.`{source}`", f"`{CATALOG}`.`{BENCH}`"
    sql(w, wh, f"CREATE SCHEMA IF NOT EXISTS {b} COMMENT 'stage 4 benchmark (disposable)'")
    for t in ("dim_produto", "dim_safra", "parametros_risco"):
        sql(w, wh, f"CREATE OR REPLACE TABLE {b}.{t} AS SELECT * FROM {s}.{t}")
    copies = f"LATERAL VIEW explode(sequence(0, {scale - 1})) r AS copia"
    sql(
        w,
        wh,
        f"""CREATE OR REPLACE TABLE {b}.dim_cliente AS
        SELECT * EXCEPT (sk_cliente, cliente_id, copia),
               {SK_EXPR} AS sk_cliente,
               cliente_id + copia * {SHIFT} AS cliente_id
        FROM {s}.dim_cliente {copies}
        WHERE sk_cliente <> -1 OR copia = 0""",
    )
    # The same file layout gold_incremental left in the source: one INSERT per source
    # file, so each bench file mixes the same months its source file mixes (a MERGE
    # that closes many months at once, as the first load or recalcular_tudo do,
    # writes files spanning 11 to 13 months; seen on 2026-12-20).
    sql(w, wh, f"DROP TABLE IF EXISTS {b}.fct_carteira_mensal")
    sql(w, wh, f"CREATE TABLE {b}.fct_carteira_mensal LIKE {s}.fct_carteira_mensal")
    files = [
        r[0]
        for r in sql(
            w, wh, f"SELECT DISTINCT _metadata.file_path FROM {s}.fct_carteira_mensal ORDER BY 1"
        )
    ]  # noqa: E501
    for path in files:
        sql(
            w,
            wh,
            f"""INSERT INTO {b}.fct_carteira_mensal BY NAME
            SELECT * EXCEPT (contrato_id, sk_cliente, cliente_id, copia),
                   concat(contrato_id, '-', copia) AS contrato_id,
                   {SK_EXPR} AS sk_cliente,
                   cliente_id + copia * {SHIFT} AS cliente_id
            FROM (SELECT * FROM {s}.fct_carteira_mensal WHERE _metadata.file_path = '{path}')
            {copies}""",
        )
    months = [
        r[0]
        for r in sql(
            w, wh, f"SELECT DISTINCT mes_referencia FROM {s}.fct_carteira_mensal ORDER BY 1"
        )
    ]  # noqa: E501
    if optimize:
        # What predictive optimization does to a clustered managed table after writes
        # (here on demand, so the measurement does not wait for its schedule).
        sql(w, wh, f"OPTIMIZE {b}.fct_carteira_mensal FULL")
    rows = int(sql(w, wh, f"SELECT count(*) FROM {b}.fct_carteira_mensal")[0][0])
    return {
        "origem": source,
        "fator_escala": scale,
        "meses": months,
        "arquivos_origem": len(files),
        "linhas_fct": rows,
        "linhas_fct_origem": int(sql(w, wh, f"SELECT count(*) FROM {s}.fct_carteira_mensal")[0][0]),
        "linhas_dim_cliente": int(sql(w, wh, f"SELECT count(*) FROM {b}.dim_cliente")[0][0]),
        "fct": table_detail(w, wh, f"{b}.fct_carteira_mensal"),
    }


def parameters(w, wh: str) -> dict:
    b = f"`{CATALOG}`.`{BENCH}`"
    months = [
        r[0]
        for r in sql(
            w, wh, f"SELECT DISTINCT mes_referencia FROM {b}.fct_carteira_mensal ORDER BY 1"
        )
    ]  # noqa: E501
    # The customer with the most contracts (the PJ skew), from a middle copy.
    top = sql(
        w,
        wh,
        f"""SELECT cliente_id FROM {b}.fct_carteira_mensal
        WHERE cliente_id BETWEEN {SHIFT * 5} AND {SHIFT * 6 - 1}
        GROUP BY 1 ORDER BY count(DISTINCT contrato_id) DESC, 1 LIMIT 1""",
    )[0][0]
    return {
        "s": b,
        "m_ini": months[max(0, len(months) - 6)],
        "m_fim": months[-1],
        "m_tri": months[max(0, len(months) - 3)],
        "cliente": int(top),
    }


def measure(w, wh: str, label: str, only: list[str] | None = None) -> dict:
    params = parameters(w, wh)
    out = {"parametros": {k: v for k, v in params.items() if k != "s"}, "consultas": {}}
    queries = {**QUERIES, **DIAGNOSIS} if only else dict(QUERIES)
    columns = [r[0] for r in sql(w, wh, f"SHOW COLUMNS IN {params['s']}.fct_carteira_mensal")]
    snapshot = "segmento" in columns
    if snapshot:
        queries["q2_inadimplencia_produto_segmento"] = Q2_SNAPSHOT
    out["q2_versao"] = "segmento no fato" if snapshot else "join com dim_cliente"
    for name, template in queries.items():
        if only and name not in only:
            continue
        runs = []
        for _ in range(RUNS):
            # The Statement Execution API opens a new session per call, so a
            # ``SET use_cached_result = false`` would not reach the query. The result
            # cache ignores comments and is looked up after constant folding (both seen
            # on 2026-12-20), so ``AND 123 > 0`` does not help either. What works is an
            # always-true predicate on the data, ``saldo_devedor > -<n>`` (balances are
            # never negative, every query reads that column, and min/max statistics
            # keep every file, so pruning is not affected). Checked below: no run may
            # come from the result cache.
            stmt = template.format(**params, nonce=time.time_ns())
            sid, _ = execute(w, wh, stmt)
            runs.append(query_metrics(w, sid))
        assert not any(r["result_from_cache"] for r in runs), f"{name} came from the cache"
        median = sorted(runs, key=lambda r: r["total_time_ms"])[len(runs) // 2]
        out["consultas"][name] = {
            "mediana": median,
            "tempos_ms": [r["total_time_ms"] for r in runs],
            "tempo_mediano_ms": statistics.median(r["total_time_ms"] for r in runs),
        }
        print(name, out["consultas"][name]["tempos_ms"], median["read_files_count"], flush=True)
    out["fct"] = table_detail(w, wh, f"{params['s']}.fct_carteira_mensal")
    return out


def layout(w, wh: str, table: str, cluster_by: str | None, optimize: bool, analyze: bool) -> dict:
    """One change to the layout of a bench table (clustering, OPTIMIZE, statistics)."""
    t = f"`{CATALOG}`.`{BENCH}`.{table}"
    done = []
    if cluster_by:
        keys = "NONE" if cluster_by == "none" else f"({cluster_by})"
        sql(w, wh, f"ALTER TABLE {t} CLUSTER BY {keys}")
        done.append(f"ALTER TABLE {table} CLUSTER BY {keys}")
    if optimize:
        full = bool(cluster_by) and cluster_by != "none"
        sql(w, wh, f"OPTIMIZE {t} FULL" if full else f"OPTIMIZE {t}")
        done.append(f"OPTIMIZE {table}{' FULL' if full else ''}")
    if analyze:
        sql(w, wh, f"ANALYZE TABLE {t} COMPUTE STATISTICS FOR ALL COLUMNS")
        done.append(f"ANALYZE TABLE {table} COMPUTE STATISTICS FOR ALL COLUMNS")
    return {"comandos": done, table: table_detail(w, wh, t)}


def save(section: str, label: str, data: dict) -> None:
    evidence = json.loads(EVIDENCE.read_text("utf-8")) if EVIDENCE.exists() else {}
    data["registrado_em"] = datetime.now(UTC).isoformat(timespec="seconds")
    evidence.setdefault(section, {})[label] = data
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text(json.dumps(evidence, indent=1, ensure_ascii=False) + "\n", "utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(prog="benchmark")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("build")
    p.add_argument("--label", default="antes")
    p.add_argument("--source", required=True)
    p.add_argument("--scale", type=int, default=1000)
    p.add_argument("--optimize", action="store_true", help="OPTIMIZE FULL after loading")
    p = sub.add_parser("measure")
    p.add_argument("--label", required=True)
    p.add_argument("--only", nargs="*")
    p = sub.add_parser("layout")
    p.add_argument("--label", required=True)
    p.add_argument("--table", default="fct_carteira_mensal")
    p.add_argument("--cluster-by")
    p.add_argument("--optimize", action="store_true")
    p.add_argument("--analyze", action="store_true")
    args = parser.parse_args()

    w = client()
    wh = warehouse_id(w)
    if args.cmd == "build":
        save("volume", args.label, build(w, wh, args.source, args.scale, args.optimize))
    elif args.cmd == "measure":
        save("medicoes", args.label, measure(w, wh, args.label, args.only))
    else:
        change = layout(w, wh, args.table, args.cluster_by, args.optimize, args.analyze)
        save("mudancas", args.label, change)


if __name__ == "__main__":
    main()
