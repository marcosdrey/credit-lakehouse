# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | concluída | #4, #5 | docs/guia/etapa-1.md |
| 2. Silver | não iniciada | — | — |
| 3. Gold e orquestração | não iniciada | — | — |
| 4. Otimização e governança | não iniciada | — | — |
| 5. Semântica e consumo | não iniciada | — | — |

## Onde paramos
Etapa 1 concluída: PR #4 na `main`, CD em dev verde (deploy + job `diario` de ponta a ponta, run 50580850855) e 6/6 testes de aceite (`docs/evidencias/etapa-1.md`). Próxima: etapa 2 (Silver), numa sessão nova.

## Pendências do Marcos
- [x] Atualizar a CLI do Databricks para 1.x (`winget upgrade Databricks.DatabricksCLI`)
- [x] Login com o perfil do projeto (`databricks auth login --profile credit-lakehouse`)
- [x] Gerar o segredo OAuth do service principal `credit-lakehouse-ci` e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`
- [x] ~~Autorizar apagar o schema `credit_core` da branch `dev` do Lakebase~~ (autorizado e apagado; o CD recria do zero com a seed)
- [x] ~~Liberar vagas de Volume no metastore~~ (liberadas 7; o CD em dev criou os 2 Volumes). Atenção: o deploy de prod vai precisar de mais 2
- [ ] Renovar o segredo OAuth do CI antes de vencer (gerado em 2026-12-20, validade de 730 dias)

## Não confirmado
- Leitura das tabelas do CD em dev pelo usuário: os schemas `dev_credit_lakehouse_ci_*` pertencem ao service principal e o Marcos não tem `USE SCHEMA`; as permissões entram na etapa 4
- Por quanto tempo um Volume apagado continua na contagem do limite de 50: não está na doc; observado que não cai na hora
- Databricks Apps lendo o Lakebase: o schema do bundle aceita `postgres` como recurso de app; testar na etapa 5
- Scopes do segredo OAuth: o conjunto escolhido (ADR 0003) cobre o deploy e o `bundle run` da etapa 0; `pipelines`, `sql`, `dashboards` e `apps` só serão exercitados nas próximas etapas
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos, catálogos e o segredo OAuth do service principal (provado pelo primeiro CI verde)
