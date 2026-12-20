# Evidência da etapa 3 — Gold e orquestração

**Pronto quando:** a reconciliação fecha em 100% (ou cada diferença é explicada por uma regra conhecida), e reparar uma execução do job não duplica dados.

## Teste de aceite

`tests/acceptance/test_etapa_3.py`, rodado em 2026-12-20 no sandbox local (`tmp_sbx_local`, job e pipeline copiados da configuração resolvida do bundle, código do branch `etapa-3/gold-e-orquestracao`), seed 42, 300 clientes, início em 2024-01-20.

```
DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_3.py -m acceptance -s -q
......
6 passed in 1519.54s (0:25:19)
```

### 1. Primeira execução: 41 dias (data de corte 2024-02-29)

`gold_incremental`: `meses_novos = ["2024-01", "2024-02"]`, `meses_reprocessados = []`.

Reconciliação de fevereiro:

| status | motivo | clientes |
|---|---|---|
| FECHADO | — | 293 |
| EXPLICADO | PAGAMENTO_APOS_FECHAMENTO_PENDENTE | 7 |

Os 7 clientes explicados (`14, 114, 121, 163, 175, 191, 208`) são **exatamente** os que o gerador, rodado em memória com a mesma seed, prevê com pagamento feito em fevereiro e lançado no core só em março.

### 2. Mais 5 dias (data de corte 2024-03-05): os pagamentos atrasados chegam

`gold_incremental`: `meses_novos = []`, `meses_reprocessados = ["2024-02"]`. Só fevereiro foi refeito (433 linhas do fato).

| mês | FECHADO | EXPLICADO |
|---|---|---|
| 2024-01 | 299 | 1 (`BUREAU_EM_QUARENTENA`: linha do bureau com data inválida) |
| 2024-02 | **300** | 0 |

Nenhuma linha `DIVERGENTE` em nenhum mês.

### 3. Falha forçada e reparo (dias de março, `falhar_apos=fct_carteira_mensal`)

Estado das tarefas na execução que falhou:

| tarefa | resultado |
|---|---|
| ddl, simular, extrair_lakebase, ingerir_arquivos, pipeline | SUCCESS |
| gold_incremental | FAILED (nas 3 tentativas: `max_retries: 2`) |
| testes_qualidade | UPSTREAM_FAILED |

Depois da falha, o fato já tinha março (1.321 linhas), mas os produtos e a reconciliação ainda estavam só com janeiro e fevereiro. Reparo com `rerun_all_failed_tasks` + `rerun_dependent_tasks` e `falhar_apos=nenhum`: resultado **SUCCESS**. Só `gold_incremental` e `testes_qualidade` rodaram de novo.

Reconciliação de março depois do reparo: 294 FECHADO e 6 EXPLICADO (`PAGAMENTO_APOS_FECHAMENTO_PENDENTE`: data de corte 2024-03-31, no dia do fechamento).

### 4. A Gold reparada é igual a um recálculo do zero

Execução só de `gold_incremental` e `testes_qualidade` com `recalcular_tudo=true` (`meses_novos = ["2024-01", "2024-02", "2024-03"]`). Impressão digital por tabela: número de linhas e soma do `xxhash64` de cada linha, sem `_processado_em`.

| tabela | linhas | hash depois do reparo = hash do recálculo |
|---|---|---|
| fct_carteira_mensal | 1.321 | 55978907792959111939 = 55978907792959111939 |
| carteira_por_safra | 6 | 23559557935198246797 = 23559557935198246797 |
| inadimplencia_over90 | 20 | -30590681828609555501 = -30590681828609555501 |
| provisao_perda_esperada | 20 | 10594904788125827086 = 10594904788125827086 |
| reconciliacao | 900 | 18747115859899430092 = 18747115859899430092 |

Fato por mês:

| mês | contratos com saldo | saldo devedor (R$) |
|---|---|---|
| 2024-01 | 99 | 7.357.100,00 |
| 2024-02 | 433 | 28.873.834,87 |
| 2024-03 | 789 | 52.924.084,31 |

### 5. Contratos

30 verificações (4 contratos × schema, não vazia, chave única, obrigatórias e regras), rodadas pelo SQL warehouse: **0 violações**.

## Grafo do job

Configuração do job do sandbox (idêntica à do bundle, sem agendamento nem e-mail), lida com `databricks jobs get`:

```
ddl                depends_on=[] python_wheel_task retries=2 interval_ms=30000 timeout_s=900
extrair_lakebase   depends_on=['simular'] python_wheel_task retries=2 interval_ms=30000 timeout_s=1800
gold_incremental   depends_on=['pipeline'] python_wheel_task retries=2 interval_ms=30000 timeout_s=2700
ingerir_arquivos   depends_on=['simular'] python_wheel_task retries=2 interval_ms=30000 timeout_s=1800
pipeline           depends_on=['extrair_lakebase', 'ingerir_arquivos'] pipeline_task retries=1 interval_ms=60000 timeout_s=3600
simular            depends_on=['ddl'] python_wheel_task retries=2 interval_ms=30000 timeout_s=3600
testes_qualidade   depends_on=['gold_incremental'] python_wheel_task retries=0 interval_ms=0 timeout_s=1200
job timeout_s 14400 max_concurrent_runs 1
```

## Testes unitários e de integração

- `uv run pytest tests/unit`: 127 passed (inclui os testes de Spark via Databricks Connect serverless).
- `tests/integration/test_end_to_end.py` (o caso que o CI roda): 7 tarefas SUCCESS e reconciliação de janeiro com 99 FECHADO e 1 EXPLICADO (bureau em quarentena), na rodada local antes do ajuste do cenário. A rodada com o cenário final é a do CI do PR (abaixo).

## Problemas encontrados pelas rodadas

1. Cota de 500 tabelas do metastore (504/500): sandbox persistente e 7 schemas de teste esquecidos apagados (autorizado). Contagem depois: 337.
2. `testes_qualidade` terminava verde mesmo com violações (`return 1` ignorado pela `python_wheel_task`): agora lança exceção.
3. Clientes que mudaram de cadastro antes da primeira carga ficavam sem versão vigente: a primeira versão vale desde o `data_cadastro`.
4. `run_now_and_wait` da SDK lança exceção quando uma tarefa falha: o teste espera por conta própria.

## CI e CD

- **CI do PR #8** (run 50671601445): ruff, 127 testes unitários (com Spark), `bundle validate` dev e prod e o teste de integração de ponta a ponta no sandbox `ci` do service principal: `4 passed in 366.23s`.
- **CD depois do #8** (run 50672538029): **falhou**. (1) O pipeline de dev, que já existia, recusou trocar a `dim_cliente` de streaming table para materialized view (`CANNOT_CHANGE_DATASET_TYPE`). Com autorização do Marcos, a tabela antiga foi apagada nos dois deploys de dev, e o pipeline passou na tentativa seguinte. (2) `testes_qualidade` falhou com `TABLE_OR_VIEW_NOT_FOUND`: o mundo de dev estava em 2024-01-05, sem mês fechado, e as tabelas da Gold não existiam. A barreira de qualidade funcionou: o job falhou.
- **Correção no PR #9**: a `gold_incremental` cria as tabelas vazias e cada contrato declara `nao_vazia_se`. CI verde (run 50675557493).
- **CD depois do #9** (run 50676698238): **success**. Job `[dev credit_lakehouse_ci] credit-lakehouse-daily`, execução 7542150309534, as 7 tarefas `SUCCESS` na primeira tentativa:
  - `gold_incremental`: `{"data_corte": "2024-01-06", "meses_novos": [], "meses_reprocessados": [], "linhas": {"parametros_risco": 5}}`
  - `testes_qualidade`: `OK: 30 verificações, nenhuma violação`
  - agendamento: `0 0 6 * * ?` (America/Sao_Paulo), `PAUSED` em dev.
- **Achado na conferência:** no deploy do CD, `email_notifications` ficou vazio. O padrão de `alert_email` é a identidade que faz o deploy, e a do service principal não é um e-mail. O e-mail agora vem da variável `ALERT_EMAIL` do GitHub (`BUNDLE_VAR_alert_email`), e o release para prod falha se ela não estiver definida.
