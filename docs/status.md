# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | concluída | #1, #2, #3 | docs/guia/etapa-0.md |
| 1. Ingestão | concluída | #4, #5 | docs/guia/etapa-1.md |
| 2. Silver | concluída | #6, #7 | docs/guia/etapa-2.md |
| 3. Gold e orquestração | concluída | #8, #9, #10 | docs/guia/etapa-3.md |
| 4. Otimização e governança | concluída | #11, #12 | docs/guia/etapa-4.md |
| 5. Semântica e consumo | validada em dev; falta a `v1.0.0` em prod | #13, #14 | docs/guia/etapa-5.md |

## Onde paramos
Etapa 5, 2026-12-26: código na `main` (#13), "Pronto quando" provado em dev (`docs/evidencias/etapa-5.md`), dashboard e app conferidos na tela. O primeiro CD da etapa falhou na reconciliação, porque a cópia pessoal avançou o relógio que dividia com o CI (runbook). A cópia do CI foi corrigida e recalculada com sucesso; o #14 separa os dois bancos e repete o CD.

Falta, nesta ordem:
1. CD do #14 verde, com `test_etapa_4` e `test_etapa_5` rodando como service principal.
2. Apagar a cópia pessoal de dev (já autorizado) e conferir a cota com `get_quota`. O `bundle destroy` não apaga o Genie Agent nem a synced table: apagar à parte.
3. Reativar o endpoint `production` do Lakebase (`spec.disabled`), com o ok do Marcos.
4. Tag `v1.0.0`, aprovação do Marcos no GitHub, primeira execução do job em prod.
5. Desativar o endpoint `dev` do Lakebase: na Free Edition ele fica 24 h ligado após cada uso, e o tempo não pode ser mudado. O CI e o CD precisam dele ligado.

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
- [x] ~~Autorizar reativar o endpoint `dev` do Lakebase~~ (autorizado e feito em 2026-12-26)
- [x] ~~Autorizar as permissões novas do CI (`tools/bootstrap.py`)~~ (autorizado e aplicado em 2026-12-26)
- [x] ~~Conferir o dashboard e o app na tela~~ (feito em 2026-12-26)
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
