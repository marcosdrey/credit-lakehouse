# Evidências da etapa 1

**Pronto quando:** rodar a ingestão duas vezes seguidas não duplica nenhuma linha.

Coletado em 2026-12-20, com o código final do PR #4, rodando o job publicado em dev (`[dev marcos_andrey_2838] credit-lakehouse-daily`). Os números vêm da saída do teste, sem edição.

## Teste de aceite

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance/test_etapa_1.py -m acceptance -s -v
```

```
tests/acceptance/test_etapa_1.py::test_first_ingestion_loads_every_table PASSED
tests/acceptance/test_etapa_1.py::test_second_ingestion_changes_nothing PASSED
tests/acceptance/test_etapa_1.py::test_new_day_brings_only_new_or_changed_rows PASSED
tests/acceptance/test_etapa_1.py::test_rerun_after_crash_duplicates_nothing PASSED
tests/acceptance/test_etapa_1.py::test_new_scr_column_reached_bronze PASSED
tests/acceptance/test_etapa_1.py::test_lakebase_matches_the_in_memory_simulation PASSED
======================== 6 passed in 669.26s (0:11:09) ========================
```

Configuração: seed 42, 300 clientes, início em 2024-02-26, ambiente descartável (`tmp_accept_*` no Postgres e no UC, subpastas `_tests/` nos Volumes), apagado no fim.

## 1 a 3. Ingestão duas vezes seguidas

Linhas e chaves distintas na Bronze depois da 1ª ingestão (5 dias simulados, com o fechamento de fevereiro) e depois da 2ª ingestão (sem gerar nada novo):

| Tabela | 1ª ingestão (linhas / chaves) | 2ª ingestão (linhas / chaves) |
|---|---|---|
| clientes | 300 / 300 | 300 / 300 |
| propostas | 110 / 110 | 110 / 110 |
| contratos | 59 / 59 | 59 / 59 |
| parcelas | 2.377 / 2.377 | 2.377 / 2.377 |
| pagamentos | 0 / 0 | 0 / 0 |
| eventos_cobranca | 0 / 0 | 0 / 0 |
| bureau_mensal_2024-02.csv | 303 | 303 |
| scr_mercado_mensal_2024-02.csv | 304 | 304 |

Contagens idênticas e nenhuma chave primária repetida. Os arquivos têm 303 e 304 linhas para 300 clientes por causa das duplicatas propositais (regra 12), que a Silver vai remover.

## 4. Mais um dia: só entra o que é novo ou alterado

| Tabela | Lakebase | Bronze | Linhas gravadas nesta execução | Gravadas com `updated_at` abaixo da marca anterior |
|---|---|---|---|---|
| clientes | 300 | 300 | 1 (mudança cadastral, regra 10) | 0 |
| propostas | 135 | 135 | 25 | 0 |
| contratos | 74 | 74 | 15 | 0 |
| parcelas | 3.094 | 3.094 | 717 | 0 |

Marcas d'água antes do dia novo: `propostas`, `contratos` e `parcelas` em `2024-03-01 17:50:46`; `clientes` em `2024-02-29 16:35:56`.

## 5. Queda entre o MERGE e a marca d'água

Depois de simular até o fechamento de março, as marcas d'água foram voltadas para os valores do passo 4. Isso reproduz o estado de uma execução que fez o MERGE e caiu antes de gravar a marca. Em seguida, a ingestão rodou de novo:

| Tabela | Lakebase | Bronze antes | Bronze depois da reexecução |
|---|---|---|---|
| clientes | 300 | 300 / 300 | 300 / 300 |
| propostas | 808 | 808 / 808 | 808 / 808 |
| contratos | 433 | 433 / 433 | 433 / 433 |
| parcelas | 17.728 | 17.728 / 17.728 | 17.728 / 17.728 |
| pagamentos | 102 | 102 / 102 | 102 / 102 |
| eventos_cobranca | 2 | 2 / 2 | 2 / 2 |

O maior `_ingestao_em` de `parcelas` ficou igual antes e depois (`2026-12-20T02:30:35.346Z`): a reexecução releu o intervalo inteiro e não reescreveu nenhuma linha, por causa da condição `s.updated_at > t.updated_at` no MERGE.

## 6. Coluna nova no `scr_mercado_mensal`

| mes_referencia | linhas com `limite_credito_mercado` | linhas | `_rescued_data` não nulo |
|---|---|---|---|
| 2024-02 | 0 | 304 | 0 |
| 2024-03 | 302 | 302 | 0 |

Na execução que recebeu o arquivo de março, a 1ª tentativa de `ingerir_arquivos` terminou `FAILED` com `UnknownFieldException` ("Some streams terminated before this command could finish!"), e a 2ª tentativa (retry da tarefa) ingeriu o arquivo com a coluna nova. A execução do job terminou `SUCCESS`. É o comportamento esperado do `addNewColumns`, documentado no ADR 0005 e no runbook.

## 7. Gerador reconstruído do banco

`test_lakebase_matches_the_in_memory_simulation`: três execuções separadas do gerador (5 + 1 + 31 dias), cada uma recarregando o estado do Lakebase, produziram o mesmo SHA-256 por tabela que uma única simulação de 37 dias em memória.

## Etapa 0 continua valendo

`tests/acceptance/test_etapa_0.py` rodado com o job novo (só as tarefas `ddl` e `simular`): `2 passed in 136.46s` (mesma seed, mesmos números; banco igual à simulação em memória).

## Unitários e CI

- `uv run pytest tests/unit`: 57 testes passando, entre eles os das regras 7 a 12 (`tests/unit/test_rules_7_to_12.py`) e os da ingestão (`tests/unit/test_ingestion.py`).
- CI do PR #4 verde (ruff, testes unitários, `bundle validate` dev e prod como o service principal).

## CD depois do merge

- PR #4 com squash na `main` (commit `3685d9d`).
- Workflow `CD (dev)`, run 50580850855: `Deploy bundle to dev` e `Run the daily job end to end` com sucesso.
- O schema `credit_core` do Lakebase dev foi recriado do zero pela seed: 5.000 clientes, 28 propostas, 13 contratos, 498 parcelas no primeiro dia.
- `tests/acceptance/test_etapa_0.py::test_last_dev_deploy_came_from_cd_after_green_ci`: 1 passed.
