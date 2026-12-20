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
    G --> V[UC Volume<br/>monthly files]
    L --> B[Bronze]
    V --> B
    B --> S[Silver<br/>Lakeflow pipeline]
    S --> GD[Gold<br/>Kimball star + data products]
    GD --> C[Metric views · AI/BI dashboard · App]
```

## Status

See [`docs/status.md`](docs/status.md). Stage-by-stage study guides (in Portuguese) live in
[`docs/guia/`](docs/guia/); architecture decisions in [`docs/adr/`](docs/adr/).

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
  Silver tables, SCD type 2 in `gold.dim_cliente` (history of income, segment and branch only).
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
databricks bundle run -t dev diario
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
