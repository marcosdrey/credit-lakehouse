# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | concluída | #4, #5 | docs/guia/etapa-1.md |
| 2. Silver | concluída | #6, #7 | docs/guia/etapa-2.md |
| 3. Gold e orquestração | não iniciada | — | — |
| 4. Otimização e governança | não iniciada | — | — |
| 5. Semântica e consumo | não iniciada | — | — |

## Onde paramos
Etapa 2 concluída: PR #6 na `main`, CD em dev verde (deploy + job `diario` com a tarefa `silver`, run 797303517767392), 5/5 testes de aceite e 7/7 de integração (`docs/evidencias/etapa-2.md`). Próxima: etapa 3 (Gold e orquestração), numa sessão nova.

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
- Scopes do segredo OAuth: deploy, `bundle run`, pipeline (CD da etapa 2) e Databricks Connect serverless (testes unitários no CI) já exercitados; `sql`, `dashboards` e `apps` só serão exercitados nas próximas etapas
- Change Data Feed automático (Runtime 19+, row tracking): não testado; a Bronze usa o modo legado pela propriedade `delta.enableChangeDataFeed` (ADR 0007)
- Framework de teste de pipeline da doc (Beta, `pyspark.pipelines.testing`): não usado; o pipeline é testado por uma cópia descartável (`tests/pipeline_copy.py`)
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos, catálogos e o segredo OAuth do service principal (provado pelo primeiro CI verde)
