# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | em andamento | — | docs/guia/etapa-1.md |
| 2. Silver | não iniciada | — | — |
| 3. Gold e orquestração | não iniciada | — | — |
| 4. Otimização e governança | não iniciada | — | — |
| 5. Semântica e consumo | não iniciada | — | — |

## Onde paramos
Etapa 1 construída no PR #4 (CI verde) e provada em dev: 6/6 testes de aceite (`docs/evidencias/etapa-1.md`). Falta: merge, CD em dev e marcar a etapa como concluída. O merge espera duas pendências do Marcos (abaixo): a autorização para recriar o schema `credit_core` e vagas de Volume para o deploy do CD.

## Pendências do Marcos
- [x] Atualizar a CLI do Databricks para 1.x (`winget upgrade Databricks.DatabricksCLI`)
- [x] Login com o perfil do projeto (`databricks auth login --profile credit-lakehouse`)
- [x] Gerar o segredo OAuth do service principal `credit-lakehouse-ci` e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`
- [ ] Autorizar apagar o schema `credit_core` da branch `dev` do Lakebase (dados de dev gerados com as regras antigas; o CD recria do zero com a seed)
- [ ] Liberar vagas de Volume no metastore: a Free Edition aceita 50 Volumes no total, e a contagem estimada está em 53 (44 visíveis, de vários projetos, mais os apagados recentemente, que ainda contam). O deploy do CD em dev precisa criar 2 (e o de prod, mais 2). Opções: apagar Volumes que não usa mais em outros catálogos, ou esperar a contagem dos apagados expirar
- [ ] Renovar o segredo OAuth do CI antes de vencer (gerado em 2026-12-20, validade de 730 dias)

## Não confirmado
- Por quanto tempo um Volume apagado continua na contagem do limite de 50: não está na doc; observado que não cai na hora
- Databricks Apps lendo o Lakebase: o schema do bundle aceita `postgres` como recurso de app; testar na etapa 5
- Scopes do segredo OAuth: o conjunto escolhido (ADR 0003) cobre o deploy e o `bundle run` da etapa 0; `pipelines`, `sql`, `dashboards` e `apps` só serão exercitados nas próximas etapas
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos, catálogos e o segredo OAuth do service principal (provado pelo primeiro CI verde)
