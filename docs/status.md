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
Etapa 0: gerador, bundle, bootstrap do Lakebase, probes da Free Edition (ADR 0002), ADRs 0003-0004, guia e teste de aceite prontos na branch `etapa-0/generator`. Determinismo provado em dev (2 execuções do job com hashes idênticos). Proteção da `main` e environment `prod` configurados. Falta: o Marcos gravar os 3 secrets do CI; então abrir o PR, CI verde, merge, CD em dev e a 3ª parte do teste de aceite.

## Pendências do Marcos
- [x] Atualizar a CLI do Databricks para 1.x (`winget upgrade Databricks.DatabricksCLI`)
- [x] Login com o perfil do projeto (`databricks auth login --profile credit-lakehouse`)
- [ ] Gerar o segredo OAuth do service principal `credit-lakehouse-ci` (Settings → Identity and access → Service principals → Secrets) e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`

## Não confirmado
- Databricks Apps lendo o Lakebase: o schema do bundle aceita `postgres` como recurso de app; testar na etapa 5
- Segredo OAuth do service principal: a doc confirma; a prova prática é o primeiro CI verde
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos e catálogos
