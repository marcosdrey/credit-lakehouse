# Evidências — Etapa 2 (Silver)

**Pronto quando:** uma mudança de renda no Lakebase vira uma nova versão na `dim_cliente`.

Todas as execuções foram em dev (workspace Free Edition), em 2026-12-20, sobre cópias descartáveis (schemas `tmp_accept_*`, `tmp_it_*` e uma cópia temporária do pipeline implantado), apagadas no fim de cada teste.

## 1. Teste de aceite — `tests/acceptance/test_etapa_2.py`

```
tests/acceptance/test_etapa_2.py::test_first_run_has_one_current_version_per_customer PASSED
tests/acceptance/test_etapa_2.py::test_income_change_opens_a_new_version_and_closes_the_old PASSED
tests/acceptance/test_etapa_2.py::test_rerun_without_changes_opens_no_version PASSED
tests/acceptance/test_etapa_2.py::test_quarantines_hold_exactly_the_injected_dirt PASSED
tests/acceptance/test_etapa_2.py::test_event_log_counts_the_quarantined_payments PASSED
======================== 5 passed in 694.05s (0:11:34) ========================
```

Cenário: seed 42, 300 clientes, 45 dias a partir de 2024-01-20 (fechamentos de janeiro e fevereiro).

### A mudança de renda (cliente 1)

| Momento | `renda_mensal` | `__START_AT` | `__END_AT` |
|---|---|---|---|
| Antes da mudança | 2497.72 | 2024-01-19 08:00:00 | *(nulo)* |
| Depois do `UPDATE` no Lakebase + ingestão + pipeline | 2497.72 | 2024-01-19 08:00:00 | 2026-12-20 15:27:16.23707 |
| | **3497.72** | 2026-12-20 15:27:16.23707 | *(nulo)* |
| Depois de mais uma execução sem mudanças | *(igual à linha acima: nenhuma versão nova)* | | |

`dim_cliente` inteira: 300 linhas e 300 vigentes → 301 linhas e 300 vigentes → 301 e 300 (reexecução sem mudança).

### Quarentenas × sujeira injetada pela seed

O "esperado" vem de uma simulação em memória dos mesmos 45 dias (`expected_dirt`).

| Tabela / medida | Encontrado | Esperado |
|---|---|---|
| `pagamentos` (válidos) | 163 | 163 |
| `pagamentos_quarentena` (`contrato_existe`) | 9 | 9 |
| pagamentos com `chegou_apos_fechamento` | 6 | 6 |
| `bureau_mensal` | 599 | 599 |
| `bureau_mensal_quarentena` (`data_referencia_valida`) | 1 | 1 |
| duplicatas removidas do bureau | 4 | 4 |
| `scr_mercado_mensal` | 600 | 600 |
| `scr_mercado_mensal_quarentena` | 0 | 0 |
| duplicatas removidas do SCR | 7 | 7 |
| `clientes_quarentena` | 0 | 0 (o gerador só cria CPF/CNPJ válidos) |

### Métricas de qualidade no event log (`_event_log_silver`, soma de todos os updates)

| Dataset.regra | Passaram | Falharam |
|---|---|---|
| `pagamentos_validados.contrato_existe` | 163 | **9** (igual à quarentena) |
| `clientes_validados.documento_valido` | 301 | 0 (300 clientes + a mudança de renda) |
| `bureau_mensal_preparado.data_referencia_valida` | 1797 | 3 |
| `scr_mercado_mensal_preparado.sem_dados_resgatados` | 1800 | 0 |
| `auto_cdc_parcelas.contrato_id_presente` | 19363 | 0 |

Os números do bureau e do SCR são 3 vezes os da tabela (599 × 3, 1 × 3, 600 × 3) porque são **materialized views**: cada um dos 3 updates recalculou a MV e contou as linhas de novo. Nas streaming tables cada linha é contada uma vez, por isso a soma dos pagamentos bate com a quarentena.

## 2. Teste de integração — `tests/integration/test_silver_pipeline.py`

Bronze escrita à mão, cópia descartável do pipeline, um update a cada mudança.

```
test_document_standardized_and_invalid_one_quarantined PASSED
test_first_load_opens_one_current_version_per_valid_customer PASSED
test_income_change_opens_a_new_version PASSED
test_untracked_change_updates_in_place PASSED
test_late_change_lands_in_the_right_place PASSED
test_rerun_without_changes_changes_nothing PASSED
test_payments_orphan_quarantined_and_late_posting_flagged PASSED
======================== 7 passed in 296.07s (0:04:56) ========================
```

`dim_cliente` do cliente 1 depois da mudança **fora de ordem** (renda 5.000 em T3 chegou antes da renda 4.000 em T2):

| renda | `__START_AT` | `__END_AT` |
|---|---|---|
| 3000.00 | 2024-01-10 08:00 | 2024-02-10 08:00 |
| 4000.00 | 2024-02-10 08:00 | 2024-03-10 08:00 |
| 5000.00 | 2024-03-10 08:00 | *(nulo)* |

`silver.clientes` (SCD 1) do cliente 1: 5000.00. A mudança atrasada não sobrescreveu a mais nova. O cliente 2 mudou só o nome (coluna sem histórico) e continuou com uma versão só, já com o nome novo.

## 3. Testes unitários

`uv run pytest tests/unit`: 93 passaram, incluindo 6 testes com Spark real (Databricks Connect serverless) das funções de limpeza. A validação de CPF/CNPJ conferiu 247 documentos contra a implementação de referência do gerador.

## 4. Deploy em dev

`databricks bundle deploy -t dev` criou o pipeline `pipeline_silver` e acrescentou a tarefa `silver` ao job. O update manual do pipeline em dev terminou `COMPLETED`: 5.000 clientes na Silver, 1.509 com o CPF/CNPJ mascarado na origem (30%, como a regra 12 injeta) e 5.000 versões vigentes na `dim_cliente`. 
### CD depois do merge do PR #6

Workflow `CD (dev)`, run 50644855393 (https://github.com/marcosdrey/credit-lakehouse/actions/runs/50644855393), verde em 3m45s. O `bundle deploy` criou `pipelines.pipeline_silver`, e o job `diario` (run 797303517767392, como o service principal do CI) terminou `SUCCESS`:

| Tarefa | Resultado | Duração |
|---|---|---|
| ddl | SUCCESS | 28 s |
| simular | SUCCESS | 18 s |
| extrair_lakebase | SUCCESS | 64 s |
| ingerir_arquivos | SUCCESS | 22 s |
| silver | SUCCESS | 92 s |

O CI do PR #6 rodou os 93 testes unitários sem pular nenhum, inclusive os 6 com Spark via Databricks Connect serverless, autenticados como o service principal (OAuth M2M).
