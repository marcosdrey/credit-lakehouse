# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | concluída | #4, #5 | docs/guia/etapa-1.md |
| 2. Silver | concluída | #6, #7 | docs/guia/etapa-2.md |
| 3. Gold e orquestração | concluída | #8, #9, #10 | docs/guia/etapa-3.md |
| 4. Otimização e governança | concluída | #11, #12 | docs/guia/etapa-4.md |
| 5. Semântica e consumo | em andamento (falta validar em dev) | branch `etapa-5/semantica-e-consumo` | — |

## Onde paramos
Etapa 5, 2026-12-25: o código está na branch `etapa-5/semantica-e-consumo`, sem PR, porque todo o compute da conta está bloqueado (`DENY_NEW_AND_EXISTING_RESOURCES`; provável cota estourada, ver runbook). Passam os testes unitários sem Spark (165), o ruff e o `bundle validate -t dev`. Nada foi executado no Databricks.

Atualização de 2026-12-26: o serverless e o SQL warehouse **voltaram** no mesmo dia. A causa do bloqueio não foi confirmada (o workspace não mostra aviso de cota). Passaram os 15 testes de Spark que faltavam. A metric view compila no Unity Catalog, mas os números ainda não foram comparados: a `fct_carteira_mensal` está vazia nas duas cópias de dev, porque nenhum mês fechou no relógio simulado. O job precisa avançar dias suficientes para fechar meses.

O Lakebase continua recusando conexão: os endpoints `primary` das branches `dev` e `production` estão com `disabled: true`, e a doc diz que só voltam com esse campo em `false`. O projeto foi alterado em 2026-12-22 04:35Z, 4 segundos depois do último uso; não se sabe quem desativou. Os dois endpoints têm 1 CU fixo e só suspendem após 24 h sem uso (`suspend_timeout_duration: 86400s`), o que pode ter gastado muita cota.

Quando o compute voltar, nesta ordem:
1. `uv run pytest tests/unit` com o perfil (15 testes de Spark ainda não rodaram; um é novo, o da `customer_summary`).
2. `tools/bootstrap.py --ci-sp-application-id b07eadda-b551-4eb9-b294-5d5236512dbf` (permissões novas do CI, ADR 0011).
3. `bundle deploy -t dev`, `bundle run -t dev diario`, `bundle run -t dev consulta` e `tests/acceptance/test_etapa_5.py`. Abrir o dashboard e o app e conferir na tela.
4. Fazer as 5 perguntas de `semantic/genie.yml` ao Genie e guardar as respostas.
5. PR, CI, merge e CD. Depois: evidência, guia da etapa 5, README e ADR 0011 como aceito.
6. Apagar a cópia pessoal de dev (já autorizado, ver abaixo), conferir a cota com `get_quota` e só então criar a tag `v1.0.0`.

## Pendências do Marcos
- [x] ~~Dar ao service principal `credit-lakehouse-ci` a permissão ASSIGN na governed tag `pii`~~ (feito em 2026-12-20; o CI passou a marcar as colunas)
- [x] ~~Liberar vagas na cota de 500 tabelas~~ (autorizado e apagado o sandbox local em 2026-12-20; `get_quota` confirmou 446/500 em 2026-12-21). Os 7 `tmp_accept_*` do catálogo espelho `credit_core_dev` (42 vagas) não podem ser apagados: o catálogo é somente leitura. Se a cota apertar de novo, só apagar projetos antigos da conta resolve
- [x] ~~Gravar o e-mail dos alertas como variável do GitHub (`ALERT_EMAIL`)~~ (gravado em 2026-12-20; conferido em 2026-12-25)
- [x] Apagar a cópia pessoal de dev: **autorizado pelo Marcos em 2026-12-25, ainda não apagada**. Fazer depois de validar a etapa 5 nela e antes da `v1.0.0` (`databricks bundle destroy -t dev`, schemas `dev_marcos_andrey_2838_*`, 60 tabelas). Prod precisa de cerca de 63 tabelas, e só há 53 vagas (447/500 em 2026-12-25). A cópia do CI (`dev_credit_lakehouse_ci_*`) continua
- [x] ~~Liberar vagas na cota de 500 tabelas do metastore~~ (autorizado e apagados os 7 schemas `tmp_accept_*`; a contagem caiu de 504 para 337). Atenção: as etapas 4 e 5 e o deploy de prod vão criar mais tabelas; se a cota apertar de novo, apagar projetos antigos da conta
- [x] Atualizar a CLI do Databricks para 1.x (`winget upgrade Databricks.DatabricksCLI`)
- [x] Login com o perfil do projeto (`databricks auth login --profile credit-lakehouse`)
- [x] Gerar o segredo OAuth do service principal `credit-lakehouse-ci` e gravar `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET` com `gh secret set`
- [x] ~~Autorizar apagar o schema `credit_core` da branch `dev` do Lakebase~~ (autorizado e apagado; o CD recria do zero com a seed)
- [x] ~~Liberar vagas de Volume no metastore~~ (liberadas 7; o CD em dev criou os 2 Volumes). Atenção: o deploy de prod vai precisar de mais 2
- [x] ~~Ver se há aviso de cota no workspace~~ (não há, 2026-12-26)
- [ ] Autorizar reativar o endpoint `dev` do Lakebase, com suspensão mais curta, e rodar o `tools/bootstrap.py` (permissões do CI)
- [ ] Renovar o segredo OAuth do CI antes de vencer (gerado em 2026-12-20, validade de 730 dias)

## Não confirmado
- Cota de tabelas do metastore: os schemas de pipeline contam as tabelas internas (o Silver de dev mostra 14 e conta 35). `list_quotas()` devolve um valor em cache, enquanto `get_quota()` força o recálculo (confirmado em 2026-12-21: 517 em cache, 446 recalculado). Ainda não confirmado se uma tabela apagada sai da contagem já no primeiro `get_quota`
- Deploy em prod da etapa 3: prod nunca recebeu deploy, então a troca de tipo da `dim_cliente` não o afeta. Mas qualquer mudança futura de tipo de tabela de pipeline exige apagar a tabela antiga antes (runbook)
- Se um analista precisa de `EXECUTE` nas funções de máscara e filtro para consultar a `dim_cliente`: a doc diz que o filtro roda com os direitos de quem o definiu, mas o projeto não tem um usuário analista para testar
- Por quanto tempo um Volume apagado continua na contagem do limite de 50: não está na doc; observado que não cai na hora
- Metric view com `semiadditive`, desenho do dashboard e app lendo o Lakebase: escritos, mas ainda não executados (ADR 0011)
- Scopes do segredo OAuth: deploy, `bundle run`, pipeline (CD da etapa 2) e Databricks Connect serverless (testes unitários no CI) já exercitados; `sql`, `dashboards` e `apps` só serão exercitados nas próximas etapas
- Change Data Feed automático (Runtime 19+, row tracking): não testado; a Bronze usa o modo legado pela propriedade `delta.enableChangeDataFeed` (ADR 0007)
- Framework de teste de pipeline da doc (Beta, `pyspark.pipelines.testing`): não usado; o pipeline é testado por uma cópia descartável (`tests/pipeline_copy.py`)
- Tudo o mais do checklist da seção 6 do CLAUDE.md foi testado e funciona (ADR 0002), inclusive `system.lakeflow`, grupos, catálogos e o segredo OAuth do service principal (provado pelo primeiro CI verde)
