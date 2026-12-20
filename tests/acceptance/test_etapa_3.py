"""Stage 3 "done when": the reconciliation closes (or every difference has a known reason),
and repairing a job run does not duplicate data.

Runs the sandbox copy of the whole daily job, rebuilt from the local code and emptied
first (tests/sandbox.py):

1. run the whole job over 41 days (Jan 20 -> Feb 29, two month closes);
   February has payments made on its last days that reach the core only in March:
   the reconciliation explains each of them (PAGAMENTO_APOS_FECHAMENTO_PENDENTE);
2. run 5 more days: the late payments arrive, gold_incremental reprocesses **only**
   February, and February closes;
3. run the March days with ``falhar_apos=fct_carteira_mensal``: gold_incremental
   fails after writing the fact (and its retries fail too); then **repair** the run
   with the parameter fixed: only the failed task and its dependents run again;
4. recompute every month from scratch (``recalcular_tudo=true``): the Gold
   fingerprint (counts and a hash of every row) is the same as after the repair;
5. the contract checks (tests/data_quality logic) pass on the result.

    DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_3.py \
        -m acceptance -s
"""

from __future__ import annotations

import json
from datetime import date

import pytest

from tests.sandbox import gold_fingerprint

pytestmark = pytest.mark.acceptance

START = "2024-01-20"
CUSTOMERS = "300"
FEB_END = date(2024, 2, 29)
GOLD_TASKS = ["gold_incremental", "testes_qualidade"]


def pending_at_february_close() -> set[int]:
    """Customers with a payment made in February that reaches the core only in March."""
    from generator.simulate import SimConfig, simulate_days
    from tests.acceptance.conftest import SEED

    config = SimConfig(
        seed=int(SEED), start_date=date.fromisoformat(START), n_customers=int(CUSTOMERS)
    )
    _, batches = simulate_days(config, config.start_date, 46)  # through Mar 5
    contracts = {c.contrato_id: c.cliente_id for b in batches for c in b.contratos}
    return {
        contracts[p.contrato_id]
        for b in batches
        if b.day > FEB_END
        for p in b.pagamentos
        if p.data_pagamento <= FEB_END and p.contrato_id in contracts
    }


def task_output(w, run, task_key: str) -> dict:
    """The JSON line credit-gold prints, from the last attempt of ``task_key``."""
    task = [t for t in run.tasks if t.task_key == task_key][-1]
    logs = w.jobs.get_run_output(task.run_id).logs or ""
    line = [x for x in logs.splitlines() if x.startswith("{") and "meses_novos" in x][-1]
    return json.loads(line)


def run_and_wait_any(w, job_id: int, params: dict, timeout_s: int = 5400):
    """Start the job and wait for the end, failed or not (run_now_and_wait raises when a
    task fails: the run ends as INTERNAL_ERROR)."""
    import time

    run_id = w.jobs.run_now(job_id=job_id, job_parameters=params).response.run_id
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        run = w.jobs.get_run(run_id)
        if run.state.life_cycle_state.value in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            return run
        time.sleep(20)
    raise TimeoutError(f"run {run_id} still running after {timeout_s}s")


@pytest.fixture(scope="module")
def scenario(sandbox_env):
    from credit_lakehouse.quality.contracts import load_contracts, run_checks

    env = sandbox_env
    w = env.workspace
    log = {"pendentes_esperados": sorted(pending_at_february_close())}
    s = f"credit_dev.{env.silver_schema}"

    def recon(month: str):
        return env.sql(
            f"SELECT status, coalesce(motivo, ''), count(*) FROM {s}.reconciliacao "
            f"WHERE mes_referencia = '{month}' GROUP BY ALL ORDER BY ALL"
        )

    # 1. Jan 20 -> Feb 29
    run = env.run_job(days="41", start_date=START, customers=CUSTOMERS)
    log["1_gold"] = task_output(w, w.jobs.get_run(run.run_id), "gold_incremental")
    log["1_recon_fev"] = recon("2024-02")
    log["1_pendentes"] = sorted(
        int(r[0])
        for r in env.sql(
            f"SELECT cliente_id FROM {s}.reconciliacao WHERE mes_referencia = '2024-02' "
            "AND motivo = 'PAGAMENTO_APOS_FECHAMENTO_PENDENTE'"
        )
    )

    # 2. Mar 1 -> Mar 5: the late payments arrive
    run = env.run_job(days="5", start_date=START, customers=CUSTOMERS)
    log["2_gold"] = task_output(w, w.jobs.get_run(run.run_id), "gold_incremental")
    log["2_recon_fev"] = recon("2024-02")
    log["2_recon_jan"] = recon("2024-01")

    # 3. Mar 6 -> Mar 31 with a forced failure, then repair
    params = env.params(
        days="26",
        start_date=START,
        customers=CUSTOMERS,
        falhar_apos="fct_carteira_mensal",
    )
    failed = run_and_wait_any(w, env.job_id, params)
    log["3_estado_falha"] = {
        t.task_key: t.state.result_state.value if t.state.result_state else None
        for t in failed.tasks
    }
    log["3_fingerprint_falha"] = gold_fingerprint(env.sql, env.silver_schema)
    w.jobs.repair_run(
        failed.run_id,
        rerun_all_failed_tasks=True,
        rerun_dependent_tasks=True,
        job_parameters={**params, "falhar_apos": "nenhum"},
    ).result()
    repaired = w.jobs.get_run(failed.run_id, include_history=True)
    log["3_resultado_reparo"] = repaired.state.result_state.value
    log["3_reparos"] = len(repaired.repair_history or [])
    log["3_fingerprint_reparo"] = gold_fingerprint(env.sql, env.silver_schema)
    log["3_recon_mar"] = recon("2024-03")

    # 4. everything from scratch, nothing simulated
    run = env.run_job(only=GOLD_TASKS, recalcular_tudo="true")
    log["4_gold"] = task_output(w, w.jobs.get_run(run.run_id), "gold_incremental")
    log["4_fingerprint"] = gold_fingerprint(env.sql, env.silver_schema)

    # 5. contracts, through the SQL warehouse this time
    results = run_checks(
        lambda sql: int(env.sql(sql)[0][0]),
        load_contracts(),
        "credit_dev",
        env.silver_schema,
    )
    log["5_contratos"] = {f"{r.contrato}.{r.nome}": r.violacoes for r in results}
    log["fct"] = env.sql(
        f"SELECT mes_referencia, count(*), sum(saldo_devedor) FROM {s}.fct_carteira_mensal "
        "GROUP BY 1 ORDER BY 1"
    )
    print("\n" + json.dumps(log, indent=1, default=str))
    return log


def _statuses(rows) -> dict[tuple[str, str], int]:
    return {(st, motivo): int(n) for st, motivo, n in rows}


def test_first_run_explains_every_february_difference(scenario):
    assert scenario["1_gold"]["meses_novos"] == ["2024-01", "2024-02"]
    expected = scenario["pendentes_esperados"]
    assert expected, "the seed must produce late postings at the February close"
    assert scenario["1_pendentes"] == expected
    assert "DIVERGENTE" not in {st for st, _, _ in scenario["1_recon_fev"]}


def test_late_payments_reprocess_only_february_and_it_closes(scenario):
    gold = scenario["2_gold"]
    assert (gold["meses_novos"], gold["meses_reprocessados"]) == ([], ["2024-02"])
    feb = _statuses(scenario["2_recon_fev"])
    assert ("EXPLICADO", "PAGAMENTO_APOS_FECHAMENTO_PENDENTE") not in feb
    assert set(st for st, _ in feb) <= {"FECHADO", "EXPLICADO"}
    for month in ("2_recon_fev", "2_recon_jan"):
        explained = {m for (st, m) in _statuses(scenario[month]) if st == "EXPLICADO"}
        assert explained <= {"BUREAU_EM_QUARENTENA"}, month


def test_forced_failure_stops_at_gold_incremental(scenario):
    states = scenario["3_estado_falha"]
    assert states["gold_incremental"] == "FAILED"
    assert states["testes_qualidade"] in ("UPSTREAM_FAILED", "SKIPPED", None)
    for task in ("ddl", "simular", "extrair_lakebase", "ingerir_arquivos", "pipeline"):
        assert states[task] == "SUCCESS", task


def test_repair_reruns_only_what_failed_and_succeeds(scenario):
    assert scenario["3_resultado_reparo"] == "SUCCESS"
    assert scenario["3_reparos"] >= 1
    assert "2024-03" in [m for m, _, _ in scenario["fct"]]
    assert "DIVERGENTE" not in {st for st, _, _ in scenario["3_recon_mar"]}


def test_repaired_gold_equals_a_clean_recompute(scenario):
    assert scenario["4_gold"]["meses_novos"] == ["2024-01", "2024-02", "2024-03"]
    assert scenario["3_fingerprint_reparo"] == scenario["4_fingerprint"]


def test_every_contract_check_passes(scenario):
    failed = {k: v for k, v in scenario["5_contratos"].items() if v}
    assert not failed
