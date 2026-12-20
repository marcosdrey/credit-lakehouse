# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | concluída | #4, #5 | docs/guia/etapa-1.md |
| 2. Silver | concluída | #6, #7 | docs/guia/etapa-2.md |
| 3. Gold e orquestração | concluída | #8, #9, #10 | docs/guia/etapa-3.md |
| 4. Otimização e governança | em andamento | #11 | docs/guia/etapa-4.md |
| 5. Semântica e consumo | não iniciada | — | — |

## Onde paramos
Etapa 4 no PR #11: os testes locais e o deploy em dev (job com 9 tarefas verdes) passam, e o aceite local passou (5 de 6 testes; o 6º, máscara vista de fora do grupo, roda no CD como service principal). O CI do PR está bloqueado na permissão ASSIGN da tag `pii` para o service principal (passo do Marcos abaixo). Depois dela: CI verde, merge, CD e a seção 3 de `docs/evidencias/etapa-4.md`.

## Pendências do Marcos
- [ ] Dar ao service principal `credit-lakehouse-ci` a permissão **ASSIGN** na governed tag `pii` (só pela interface: Catalog → Govern → Governed Tags → `pii` → Permissions → Grant permissions). Sem ela, o CI e o CD falham ao marcar as colunas de PII
- [ ] Gravar o e-mail dos alertas de falha do job como variável do GitHub (fica fora do repositório público): `gh variable set ALERT_EMAIL --body "seu-email@exemplo.com"`. Sem ela, o CD de dev não manda e-mail, e o release para prod falha de propósito
- [x] ~~Liberar vagas na cota de 500 tabelas do metastore~~ (autorizado e apagados os 7 schemas `tmp_accept_*`; a contagem caiu de 504 para 337). Atenção: as etapas 4 e 5 e o deploy de prod vão criar mais tabelas; se a cota apertar de novo, apagar projetos antigos da conta
- [x] Atualizar a CLI do Databricks para 1.x (`winget upgrade Databricks.DatabricksCLI`)
- [x] Login com o perfil do projeto (`databricks auth login --profile credit-lakehouse`)
- [x] Gerar o segredo OAuth do service principal `credit-lakehouse-ci` e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`
- [x] ~~Autorizar apagar o schema `credit_core` da branch `dev` do Lakebase~~ (autorizado e apagado; o CD recria do zero com a seed)
- [x] ~~Liberar vagas de Volume no metastore~~ (liberadas 7; o CD em dev criou os 2 Volumes). Atenção: o deploy de prod vai precisar de mais 2
- [ ] Renovar o segredo OAuth do CI antes de vencer (gerado em 2026-12-20, validade de 730 dias)

## Não confirmado
- Cota de tabelas do metastore: os schemas de pipeline contam as tabelas internas (o Silver de dev mostra 13 e conta 33). A contagem é recalculada de tempos em tempos: depois de apagar 42 tabelas, ela caiu 167. Não confirmado por quanto tempo uma tabela apagada continua contando
- Deploy em prod da etapa 3: prod nunca recebeu deploy, então a troca de tipo da `dim_cliente` não o afeta. Mas qualquer mudança futura de tipo de tabela de pipeline exige apagar a tabela antiga antes (runbook)
- Se um analista precisa de `EXECUTE` nas funções de máscara e filtro para consultar a `dim_cliente`: a doc diz que o filtro roda com os direitos de quem o definiu, mas o projeto não tem um usuário analista para testar
- Por quanto tempo um Volume apagado continua na contagem do limite de 50: não está na doc; observado que não cai na hora
- Databricks Apps lendo o Lakebase: o schema do bundle aceita `postgres` como recurso de app; testar na etapa 5
- Scopes do segredo OAuth: deploy, `bundle run`, pipeline (CD da etapa 2) e Databricks Connect serverless (testes unitários no CI) já exercitados; `sql`, `dashboards` e `apps` só serão exercitados nas próximas etapas
- Change Data Feed automático (Runtime 19+, row tracking): não testado; a Bronze usa o modo legado pela propriedade `delta.enableChangeDataFeed` (ADR 0007)
- Framework de teste de pipeline da doc (Beta, `pyspark.pipelines.testing`): não usado; o pipeline é testado por uma cópia descartável (`tests/pipeline_copy.py`)
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos, catálogos e o segredo OAuth do service principal (provado pelo primeiro CI verde)
