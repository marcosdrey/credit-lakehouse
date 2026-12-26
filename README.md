# credit-lakehouse

A fictional bank's credit data platform, built end to end on the **Databricks Free Edition** at zero cost.

A deterministic simulator plays the role of a credit core system: every day it writes proposals,
contracts, installments, payments, renegotiations and collection events into **Lakebase**
(Databricks-managed Postgres), and drops monthly bureau and market-registry files into a volume. A lakehouse
pipeline turns that movement into portfolio by vintage, delinquency and expected-loss provisioning,
served in a dashboard and an app.

> All data is fictional. Business rules are didactic and public; no rule comes from a real bank.
> Generated CPF/CNPJ numbers have valid check digits but belong to no one.

## Architecture

```mermaid
flowchart LR
    G[Generator<br/>Python, fixed seed] --> L[(Lakebase<br/>credit core)]
    G --> V[UC volume<br/>monthly files]
    L -->|watermark + MERGE| B[Bronze]
    V -->|Auto Loader| B
    B --> S[Silver<br/>Lakeflow pipeline<br/>quarantine, SCD 2]
    S --> GD[Gold<br/>Kimball star + data products<br/>reconciliation]
    GD --> Q{Quality tests<br/>from contracts}
    Q --> MV[[Metric view]]
    MV --> D[AI/BI dashboard]
    MV --> GE[Genie Agent]
    Q --> ST[(Synced table<br/>Lakebase)]
    ST --> A[Lookup app<br/>Databricks Apps]
```

One Lakeflow Job runs everything. Unity Catalog (grants, masks, row filter, tags) and
GitHub Actions + Declarative Automation Bundles cut across all layers.

## Status

See [`docs/status.md`](docs/status.md); architecture decisions are in [`docs/adr/`](docs/adr/).

| Stage | What it delivers | Study guide (Portuguese) |
|---|---|---|
| 0 | Repository, bundle, CI/CD, Lakebase core and generator | [etapa-0](docs/guia/etapa-0.md) |
| 1 | Incremental ingestion and Auto Loader | [etapa-1](docs/guia/etapa-1.md) |
| 2 | Silver pipeline, quarantine, SCD type 2 | [etapa-2](docs/guia/etapa-2.md) |
| 3 | Gold star schema, data products, reconciliation, single job | [etapa-3](docs/guia/etapa-3.md) |
| 4 | Performance and governance | [etapa-4](docs/guia/etapa-4.md) |
| 5 | Semantic layer, dashboard, Genie Agent and app | [etapa-5](docs/guia/etapa-5.md) |

## Stage 0 — Foundation

- Repository, Python project (`uv`, `ruff`, `pytest`), Conventional Commits.
- Declarative Automation Bundle with separate `dev` and `prod` targets.
- GitHub Actions: CI on every PR, CD to `dev` on merge, release to `prod` on `v*` tags with manual approval.
- Lakebase credit core and the generator with business rules 1 to 6 (profile, score, products, rate,
  approval, Price amortization table).

## Stage 1 — Ingestion

- Generator rules 7 to 12: payments and delinquency bands, renegotiation linked to the original
  contract, didactic risk stage, ~2% monthly registration changes, seasonality and deliberate dirt
  (masked CPFs, two date formats, duplicates, late-posted and orphan payments, a new file column).
- Monthly CSV files (`bureau_mensal`, `scr_mercado_mensal`) written to a UC volume at each month close.
- Bronze from Lakebase: incremental extraction by `updated_at` watermark + `MERGE` by primary key;
  the watermark moves only after the merge, so a crash in between only causes a harmless re-read.
- Bronze from files: Auto Loader with `availableNow`, schema hints and `addNewColumns` evolution.
- One daily Lakeflow Job: `ddl → simular → (extrair_lakebase ‖ ingerir_arquivos)`.
- Proven by `tests/acceptance/test_etapa_1.py`: running ingestion twice duplicates nothing,
  including after a simulated crash. See `docs/adr/0005`.

## Stage 2 — Silver

- One Lakeflow pipeline (serverless, triggered) declared in the bundle (`resources/silver.pipeline.yml`),
  started by the daily job right after ingestion.
- Lakebase entities: the pipeline streams the Bronze **change data feed** (Bronze is updated by
  `MERGE`, which would break a plain stream) and applies it with **AUTO CDC**: SCD type 1 in the
  Silver tables, SCD type 2 in `silver.clientes_historico` (history of income, segment and branch
  only), which `gold.dim_cliente` reads since stage 3.
  Out-of-order changes are resolved by `sequence_by = updated_at`. See `docs/adr/0007`.
- Monthly files: materialized views with deduplication by customer and month, dates parsed from
  two formats, the new SCR column typed.
- Quality: rules as *warn* expectations in a private dataset (metrics in the event log, published as
  the `_event_log_silver` table), then a clean table and a `<name>_quarentena` table with the reason
  (invalid CPF/CNPJ, orphan payment, unparseable date, rescued data). See `docs/adr/0006`.
- CPF/CNPJ check digits validated with native Spark functions only (no Python UDF).
- Every table and column carries a comment in Unity Catalog.
- Tests: Spark unit tests through Databricks Connect serverless, an integration test that runs a
  disposable copy of the pipeline on hand-made Bronze data (including a late change), and
  `tests/acceptance/test_etapa_2.py`: an income change in Lakebase becomes a new version in
  `dim_cliente`, a rerun opens none, and the quarantines hold exactly the injected dirt.

## Stage 3 — Gold and orchestration

- **Kimball star** (`docs/adr/0008`): `dim_cliente` (SCD type 2, one surrogate key per version,
  `xxhash64(cliente_id, valido_de)`), `dim_produto`, `dim_tempo`, `dim_safra`, each with an
  unknown member (`-1`), and two facts: `fct_carteira_mensal` (one row per contract and closed
  month with outstanding principal) and `fct_pagamentos` (one row per valid payment). Facts link
  to the customer version **valid at the reference date**.
- **Split**: dimensions and `fct_pagamentos` are materialized views in the same Lakeflow pipeline
  as the Silver (`src/pipelines/gold.py`). The monthly tables are written by the
  `gold_incremental` task in PySpark: it computes the **affected months** (newly closed months
  plus the month of every payment posted after the close) and rewrites only those, with
  `MERGE ... WHEN NOT MATCHED BY SOURCE AND mes_referencia IN (...) THEN DELETE`. A watermark
  moves only after every table is written, so a retry or a repair recomputes the same months.
- **Data products** with a YAML contract each (`contracts/`): `carteira_por_safra`,
  `inadimplencia_over90` and `provisao_perda_esperada` (didactic PD × LGD × EAD, with PD and LGD
  per delinquency band in `gold.parametros_risco`, loaded from a versioned CSV; **not a real risk
  model**).
- **Reconciliation** (`gold.reconciliacao`): balance, overdue amount and days late per customer and
  month against `scr_mercado_mensal`, and the over-90 restriction against `bureau_mensal`. Every
  row is `FECHADO`, `EXPLICADO` (with the known rule in `motivo`) or `DIVERGENTE` (a failure).
- **One job**: `ddl → simular → (extrair_lakebase, ingerir_arquivos) → pipeline → gold_incremental
  → testes_qualidade`, with retries, per-task timeouts, a failure e-mail (bundle variable
  `alert_email`) and a daily schedule, paused to
  save the Free Edition quota (`schedule_pause_status: UNPAUSED` turns it on in prod).
- **Quality tests** are generic: `credit_lakehouse.quality` turns every contract into SQL checks
  (schema, non-empty, unique key, required columns, the contract rules). The job runs them in
  `testes_qualidade`; `tests/data_quality` runs them on the published tables.
- **Tests**: `tests/sandbox.py` builds a disposable copy of the whole job from the local code
  (wheel and sources uploaded to a temporary folder, job and pipeline read from the resolved
  bundle). The CI runs one end-to-end case on every pull request
  (`tests/integration/test_end_to_end.py`). `tests/acceptance/test_etapa_3.py` proves the
  "done when": late payments reprocess only their month, a forced failure is repaired, and the
  repaired Gold equals a clean recompute.
- What to do when the job fails: `docs/runbook.md`.

## Stage 4 — Optimization and governance

- **Measured, not guessed** (`docs/adr/0009`): `tools/perf/benchmark.py` copies the real Gold
  with a TPC-style **scale factor** (×1000 → 95.2M fact rows, keeping the real file layout), runs
  five typical queries five times each and reads the query profile metrics from the Query
  History API (files read/pruned, bytes, task time), with the result cache provably off.
- The slowest query (delinquency by product and segment) was a shuffled hash join between the
  monthly fact and a 6M-version SCD 2 dimension, only to fetch `segmento`. Fix: the periodic
  snapshot now stores the **segment at the reference date** (resolved once at write time):
  **889 → 667 ms, 632 → 9.9 MB read, task time 1681 → 381 ms**. Tried without gain and kept in
  the ADR: dimension clustering, statistics, a forced broadcast (slower).
- `fct_carteira_mensal` uses **liquid clustering** by `(mes_referencia, sk_produto)` (a
  product query reads 1 file instead of 5) and explicit VACUUM/log retention; predictive
  optimization (on in this metastore) runs OPTIMIZE, VACUUM and ANALYZE. Existing tables evolve
  in place (`ADD COLUMNS`, `CLUSTER BY`, `OPTIMIZE FULL`) and the history is recomputed once.
- **Governance as code** (`docs/adr/0010`): account groups `analistas` (Gold only, PII masked,
  pilot branches only) and `engenharia` (everything in dev); least-privilege grants (catalog in
  `tools/bootstrap.py`, Gold schema in the bundle); `dim_cliente` declares **column masks** on
  CPF/CNPJ and income and a **row filter** by branch (mapping table `governanca.acesso_agencia`)
  in its pipeline definition; governed tag `pii` on every CPF and income column; **ABAC**
  policies mask tagged columns in Bronze and Silver, with the job identity excepted so the
  pipeline never stores masked data.
- `tests/acceptance/test_etapa_4.py` proves it: the slowest query got faster with fewer files
  read; a member of `engenharia` sees CPF in clear, the CI service principal (run by CD) sees it
  masked; the row filter returns only the mapped branches.

## Stage 5 — Semantics and consumption

- **One definition per measure** (`docs/adr/0011`): the metric view `carteira_credito`
  (`semantic/carteira_credito.yml`) holds balance, over 90, contracts and the didactic provision.
  Balances are **semi-additive**: a query without a month returns the last one, never the sum.
- **AI/BI dashboard as code** (`resources/carteira.dashboard.yml`), whose only dataset is the
  metric view, with month, product and segment filters.
- **Genie Agent** in Portuguese (`semantic/genie.yml`). `tools/ask_genie.py` checks the rows and
  the text of its answers: the first version wrote 0.89% as "88.7%" on top of a correct query.
- **Reverse ETL**: `gold.cliente_resumo`, with the tax id stored already masked, is copied to
  Lakebase by a synced table. The Flask **app** (`app/`) reads only that table, with its own
  identity, a short-lived token and a read-only session.
- `semantica` and `sincronizar_app` run after the quality tests, so a broken Gold never reaches
  a consumer.
- `tests/acceptance/test_etapa_5.py` compares the same five numbers in Gold, metric view, Lakebase
  and the running app.

## Running it

Prerequisites: `uv`, the Databricks CLI (>= 1.30), a Databricks Free Edition workspace and a CLI profile.

```bash
uv sync
uv run ruff check
uv run pytest                       # unit tests (Spark ones are skipped without a workspace)
```

Provisioning a workspace from scratch takes two steps:

```bash
# 1. Shared, one-of-a-kind infrastructure (idempotent): Lakebase project and branches,
#    UC catalogs, grants for the CI service principal. See docs/adr/0004.
DATABRICKS_CONFIG_PROFILE=<profile> uv run python tools/bootstrap.py --ci-sp-application-id <id>

# 2. Everything else, per environment
databricks bundle deploy -t dev
databricks bundle run -t dev diario --params days=182   # enough simulated days for over 90
databricks bundle run -t dev consulta                   # starts the app (it stops after 24 h)
```

Production is deployed only by the release workflow (tag `v*` + manual approval).

## Delivery flow

```mermaid
flowchart LR
    PR[Pull request] -->|CI: ruff, pytest, bundle validate| M[main]
    M -->|CD: deploy dev + run daily job| D[dev]
    T[tag v*] -->|approval in GitHub environment prod| P[prod]
```

CI authenticates as a service principal with OAuth M2M (no personal tokens). See `docs/adr/0003`.

## License

MIT
