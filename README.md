# credit-lakehouse

A fictional bank's credit data platform, built end to end on the **Databricks Free Edition** at zero cost.

A deterministic simulator plays the role of a credit core system: every day it writes new customers'
proposals, contracts and installments into **Lakebase** (Databricks-managed Postgres). A lakehouse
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

## Running locally

```bash
uv sync
uv run ruff check
uv run pytest
```

Deploying needs the Databricks CLI and a profile for your workspace:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

## License

MIT
