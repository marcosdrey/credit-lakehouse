# Evidência da etapa 4 — Otimização e governança

**Pronto quando:** a consulta mais lenta melhora, com evidência no query profile, e a máscara de CPF funciona por grupo.

## 1. Desempenho

Dados brutos: [`etapa-4-desempenho.json`](etapa-4-desempenho.json), gerado por `tools/perf/benchmark.py`. Métricas da Query History API (as mesmas do query profile), 5 execuções por consulta, valendo a mediana. Nenhuma execução veio do cache de resultados (`result_from_cache = false` em todas).

**Volume.** Gold real do sandbox (gerador com seed 42, 5.000 clientes, 2024-01-01 a 2025-12-31: 95,222 linhas no fato, em 5 arquivos com meses misturados), copiada com **fator de escala 1000**: 95,222,000 linhas no fato (805 MB, 5 arquivos) e 5,977,001 versões na `dim_cliente`. Volumes menores (fatores 50 e 400) foram tentados antes: neles as consultas ficavam no custo fixo do warehouse (cerca de 500 ms), e a diferença se perdia no ruído.

### Antes × depois

O "depois" tem as duas mudanças adotadas: o `segmento` gravado no fato e o liquid clustering por `(mes_referencia, sk_produto)`, com `OPTIMIZE FULL`. A `q2` do "depois" lê o segmento do fato (segmento no fato).

| Consulta | Antes (mediana) | Depois (mediana) | Arquivos lidos / podados antes → depois | Bytes lidos antes → depois | Tempo de tarefa antes → depois |
|---|---|---|---|---|---|
| `q1_carteira_safra_mes` | 873 ms | 835 ms | 5/1 → 7/4 | 2.6 MB → 15.7 MB | 1372 → 1232 ms |
| `q2_inadimplencia_produto_segmento` | 889 ms | 667 ms | 6/1 → 5/6 | 632.1 MB → 9.9 MB | 1681 → 381 ms |
| `q3_historico_cliente` | 653 ms | 658 ms | 0/0 → 0/0 | 77.2 MB → 161.7 MB | 380 → 374 ms |
| `q4_provisao_estagio` | 740 ms | 792 ms | 5/1 → 5/6 | 2.6 MB → 9.9 MB | 840 → 703 ms |
| `q5_evolucao_produto` | 574 ms | 546 ms | 5/0 → 1/9 | 3.3 MB → 2.0 MB | 360 → 143 ms |

Como ler a tabela: o sinal estável é o de **arquivos lidos e podados** e o de **tempo de tarefa**. Os bytes lidos oscilam com o cache de disco do warehouse: a mesma consulta lê menos bytes remotos quando os arquivos já estão no SSD local. A `q3` (histórico de um cliente) não melhorou, e isso era esperado: nenhuma chave de clustering é o cliente, e ela já fica no custo fixo do warehouse (tarefa de cerca de 380 ms).

**A mais lenta era a `q2`** (inadimplência por produto e segmento): 889 → 667 ms (−25%), 632 → 9,9 MB lidos, 1.681 → 381 ms de tarefa. A `q4` variou +7%, dentro do ruído das 5 execuções.

### Diagnóstico da q2 (trecho do plano, `EXPLAIN FORMATTED`)

```
(6) PhotonScan parquet credit_dev.tmp_bench.dim_cliente
    ReadSchema: struct<segmento:string,sk_cliente:bigint>
(7) PhotonShuffleExchangeSink   Arguments: hashpartitioning(sk_cliente, 16)
(10) PhotonShuffledHashJoin     Left keys: [sk_cliente]  Right keys: [sk_cliente]  Join type: Inner
(13) PhotonShuffleExchangeSink  Arguments: SinglePartition      <- dim_produto
(14) PhotonShuffleMapStage      Arguments: EXECUTOR_BROADCAST   <- broadcast só da dim_produto
(16) PhotonBroadcastHashJoin    Left keys: [sk_produto]
```

O fato do mês e a `dim_cliente` inteira (SCD 2) passam por shuffle só para trazer o segmento. Spill = 0 e shuffle entre nós = 0 em todas as consultas (warehouse 2X-Small). Skew: o cliente com mais contratos tem 10.

### Mudanças testadas sem ganho (uma de cada vez, sobre o "antes")

Clustering do fato por `(mes_referencia, sk_produto)`, ainda sem o segmento:

| Consulta | Mediana | Execuções (ms) | Tempo de tarefa | Bytes lidos |
|---|---|---|---|---|
| `q1_carteira_safra_mes` | 755 ms | [710, 755, 753, 762, 757] | 1230 ms | 2.0 MB |
| `q2_inadimplencia_produto_segmento` | 894 ms | [1333, 894, 889, 907, 874] | 1481 ms | 228.9 MB |
| `q3_historico_cliente` | 673 ms | [878, 678, 636, 673, 609] | 309 ms | 96.7 MB |
| `q4_provisao_estagio` | 715 ms | [806, 693, 688, 737, 715] | 682 ms | 1.4 MB |
| `q5_evolucao_produto` | 568 ms | [609, 628, 567, 542, 568] | 137 ms | 0.3 MB |

Clustering da `dim_cliente` pela chave do join (`sk_cliente`):

| Consulta | Mediana | Execuções (ms) | Tempo de tarefa | Bytes lidos |
|---|---|---|---|---|
| `q2_inadimplencia_produto_segmento` | 871 ms | [846, 770, 874, 929, 871] | 1373 ms | 228.9 MB |
| `q2c_inadimplencia_sem_cliente` | 587 ms | [578, 599, 633, 587, 559] | 255 ms | 1.1 MB |

Broadcast forçado e o custo do join (`q2c` = sem a `dim_cliente`):

| Consulta | Mediana | Execuções (ms) | Tempo de tarefa | Bytes lidos |
|---|---|---|---|---|
| `q2_inadimplencia_produto_segmento` | 866 ms | [925, 846, 884, 866, 861] | 1351 ms | 228.9 MB |
| `q2b_inadimplencia_broadcast` | 1118 ms | [1118, 1091, 1288, 1093, 1118] | 1407 ms | 228.9 MB |
| `q2c_inadimplencia_sem_cliente` | 627 ms | [636, 627, 632, 600, 571] | 252 ms | 1.1 MB |

Protótipo do segmento no fato (`q2d`), antes de mudar o código:

| Consulta | Mediana | Execuções (ms) | Tempo de tarefa | Bytes lidos |
|---|---|---|---|---|
| `q2_inadimplencia_produto_segmento` | 857 ms | [857, 851, 858, 897, 827] | 1421 ms | 228.9 MB |
| `q2d_inadimplencia_segmento_no_fato` | 660 ms | [1114, 660, 687, 645, 639] | 383 ms | 9.9 MB |

Estatísticas (`ANALYZE ... FOR ALL COLUMNS`, testado na escala 400): o plano não mudou e o tempo ficou no ruído (q2 748 → 721 ms), porque o CTAS já guardava o tamanho e o número de linhas da tabela.

## 2. Governança

Teste de aceite `tests/acceptance/test_etapa_4.py`, rodado em 2026-12-20 contra o deploy de dev do Marcos (`dev_marcos_andrey_2838_*`), depois de uma execução completa do job (9 tarefas verdes, 30 verificações de qualidade sem violação):

```
DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_4.py -m acceptance -s -q
slowest: q2_inadimplencia_produto_segmento 889 ms -> 667 ms
..s
marcos.andrey.2838@gmail.com (in engenharia) sees, e.g.: ['874...', '278...']
.
mapped ['0001', '0002']: dim_cliente returns branches ['0001', '0002']
..
5 passed, 1 skipped in 31.16s
```

- **Dentro do grupo** (`engenharia`): CPF/CNPJ com os 11 ou 14 dígitos, renda preenchida.
- **Fora do grupo** (o service principal `credit-lakehouse-ci`): o mesmo teste roda no CD depois do deploy; resultado na seção 3.
- **Filtro de linha:** a identidade mapeada só para 0001 e 0002 recebeu só essas agências; restaurado o mapeamento do código, voltaram todas.
- **Tags e ABAC:** `pii = cpf` e `pii = renda` em `bronze.clientes` e `gold.dim_cliente`; políticas `mascara_pii_cpf` e `mascara_pii_renda` no schema Bronze.

## 3. CD (fora do grupo)

Execução do CD [50696913650](https://github.com/marcosdrey/credit-lakehouse/actions/runs/50696913650), tentativa 3, em 2026-12-21, depois que a cota de tabelas do metastore voltou a 446/500 (as tentativas 1 e 2 falharam na tarefa `governanca` com `UC_RESOURCE_QUOTA_EXCEEDED`, não por código; ver o runbook).

- Deploy do bundle em dev: 15 s.
- Job `[dev credit_lakehouse_ci] credit-lakehouse-daily` de ponta a ponta: `TERMINATED SUCCESS` em 6 min 44 s, com as 9 tarefas (inclusive `governanca` e `etiquetar_pii`).
- Teste de aceite como o service principal `credit-lakehouse-ci`, que **não** está no grupo `engenharia`:

```
uv run pytest tests/acceptance/test_etapa_4.py -m acceptance -s
slowest: q2_inadimplencia_produto_segmento 889 ms -> 667 ms
*** (outside engenharia) sees, e.g.: [['*********46', None], ['*********08', None]]
mapped ['0001', '0002']: dim_cliente returns branches ['0001', '0002']
======================== 5 passed, 1 skipped in 35.15s =========================
```

O teste pulado é `test_cpf_is_clear_inside_the_group`, que só vale para quem está no grupo e passou na execução local da seção 2. Somando as duas execuções, os 6 testes passaram:

| Identidade | No grupo `engenharia`? | CPF/CNPJ | Renda |
|---|---|---|---|
| Marcos (seção 2) | sim | 11 ou 14 dígitos | preenchida |
| `credit-lakehouse-ci` (esta seção) | não | `*********46` (só os 2 últimos dígitos) | `NULL` |

**Pronto quando:** provado. A consulta mais lenta (`q2`) caiu de 889 para 667 ms, lendo 632 → 9,9 MB, com as métricas do query profile (seção 1). A máscara de CPF muda de acordo com o grupo de quem consulta (seções 2 e 3).
