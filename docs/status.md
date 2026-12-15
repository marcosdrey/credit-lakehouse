# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | em andamento | — | docs/guia/etapa-0.md |
| 1. Ingestão | não iniciada | — | — |
| 2. Silver | não iniciada | — | — |
| 3. Gold e orquestração | não iniciada | — | — |
| 4. Otimização e governança | não iniciada | — | — |
| 5. Semântica e consumo | não iniciada | — | — |

## Onde paramos
Etapa 0: repositório criado com os arquivos base. Próximo: gerador (regras 1 a 6), bundle, Lakebase e CI/CD.

## Pendências do Marcos
- [ ] Atualizar a CLI do Databricks para 1.x: `winget upgrade Databricks.DatabricksCLI` (a v0.298 não tem `postgres_catalogs` no bundle)
- [ ] Login com o perfil do projeto: `databricks auth login --host <URL do workspace> --profile credit-lakehouse`
- [ ] Gerar o segredo OAuth do service principal do CI e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`

## Não confirmado
- Criar catálogos novos: testar na etapa 0 (ADR 0002)
- Criar grupos no workspace: testar na etapa 0
- Row filters e column masks: testar na etapa 0
- ABAC com governed tags: testar na etapa 0
- Metric views: testar na etapa 0
- Genie Agents com instruções: testar na etapa 0
- System tables (custo, jobs): testar na etapa 0
- Service principal com segredo OAuth: testar na etapa 0
- Lakebase no bundle e registro no UC: a doc confirma `postgres_projects` e `postgres_catalogs`; falta testar na Free Edition
- Synced table do Lakebase: testar na etapa 0
- Databricks Apps lendo o Lakebase: testar na etapa 0
