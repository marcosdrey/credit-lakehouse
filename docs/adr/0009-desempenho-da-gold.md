# 0009. Desempenho da Gold: segmento no fato, liquid clustering e retenção explícita

Status: aceito

Contexto: a etapa 4 pede que a consulta de consumo mais lenta melhore, com evidência no query profile. A Gold real é pequena: o gerador não pode crescer muito, porque a branch do Lakebase tem 512 MB, divididos entre o dev e os sandboxes. Dois anos com 5.000 clientes dão 95.222 linhas na `fct_carteira_mensal`. O SQL warehouse é um só, de tamanho 2X-Small, com um custo fixo de cerca de 500 ms por consulta.

## Como foi medido

- **Volume:** a Gold real do sandbox (2 anos, 5.000 clientes, seed 42), copiada com **fator de escala 1.000** (técnica do TPC). Cada cliente vira 1.000 clientes com chaves deslocadas, e as distribuições ficam as do gerador. Resultado: 95.222.000 linhas no fato (805 MB) e 5.977.001 versões na `dim_cliente`. A cópia mantém o **layout de arquivos** da tabela real: cada `MERGE` que fecha vários meses grava arquivos com 11 a 13 meses misturados.
- **Consultas:** 5 consultas típicas (`tools/perf/benchmark.py`), 5 execuções cada; vale a mediana.
- **Métricas:** pela Query History API (`include_metrics`), procuradas pelo `statement_id`: tempo, bytes, arquivos lidos e podados, linhas lidas e tempo de tarefa.
- **Cache de resultados desligado** por um predicado sempre verdadeiro sobre os dados (`saldo_devedor > -<n>`). O `SET use_cached_result = false` não chega à consulta pela Statement Execution API, e o cache ignora comentários e constantes. Toda execução confere `result_from_cache = false`.

## Diagnóstico da mais lenta (q2: inadimplência por produto e segmento)

O plano (`EXPLAIN FORMATTED`) mostra um `PhotonShuffledHashJoin`: o fato do mês (4 milhões de linhas) e a `dim_cliente` inteira (6 milhões de versões, por causa do SCD 2) são redistribuídos em 16 partições pela `sk_cliente`, só para trazer o `segmento`. Sem esse join (consulta de diagnóstico `q2c`), o tempo de tarefa cai de cerca de 1.400 ms para cerca de 250 ms. O gargalo era o **modelo**, não o layout dos arquivos.

## Opções testadas (uma de cada vez)

| Mudança | Efeito na q2 | Efeito nas outras | Decisão |
|---|---|---|---|
| A. Liquid clustering do fato por `(mes_referencia, sk_produto)` + `OPTIMIZE FULL` | nenhum (889 → 894 ms) | q1 −14%; q5 lê 1 arquivo em vez de 5; fato comprimido de 805 para 694 MB | **adotada** |
| B. Estatísticas (`ANALYZE ... FOR ALL COLUMNS`) | nenhum (o CTAS já guardava tamanho e linhas; o plano não mudou) | nenhum | descartada (a predictive optimization já roda o `ANALYZE`) |
| C. Clustering da `dim_cliente` por `sk_cliente` | nenhum (894 → 871 ms, ruído) | — | descartada: a chave é um hash, sem localidade para podar |
| D. Hint `BROADCAST(c)` na `dim_cliente` | **pior** (866 → 1.118 ms): o tempo de tarefa cai, mas montar o broadcast de 6 milhões de linhas custa mais | — | descartada |
| E. `segmento` da data de referência gravado no fato | **889 → 667 ms (−25%)**, 632 → 9,9 MB, tarefa 1.681 → 381 ms | o produto `inadimplencia_over90` deixa de fazer o join | **adotada** |

Também foi testado, na escala 400, o mesmo clustering sobre um "antes" com um arquivo por mês. Ali os arquivos maiores do `OPTIMIZE` **pioraram** as consultas por mês (q1 633 → 741 ms): quando cada mês já está num arquivo próprio, o clustering só ajuda os filtros por produto.

## Decisão

1. A `fct_carteira_mensal` passa a ter o `segmento` do cliente na data de referência. É um **snapshot periódico**, e o atributo é o do momento da foto. O `gold_incremental` já resolvia a versão do cliente válida no fim do mês, então o custo do join passa a ser pago uma vez, na escrita, e não em toda consulta. A dimensão continua sendo a fonte do atributo, e a `sk_cliente` continua no fato.
2. Liquid clustering por `(mes_referencia, sk_produto)`: todo consumo filtra o mês, e o produto é o filtro seguinte. Fica no lugar de partição e `ZORDER` (o clustering aceita mudar as chaves sem reescrever a tabela e não cria partições pequenas).
3. Retenção explícita (os padrões do Delta, escritos para ninguém precisar adivinhar): `delta.deletedFileRetentionDuration = interval 7 days` (janela de time travel) e `delta.logRetentionDuration = interval 30 days`. A predictive optimization está ligada no metastore (`DESCRIBE CATALOG EXTENDED credit_dev`: `ENABLE (inherited from METASTORE)`) e roda `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinha. Por isso não há tarefa agendada de manutenção.
4. Deletion vectors: já vêm ligados nas tabelas da Silver (`delta.enableDeletionVectors = true` no `SHOW TBLPROPERTIES`), nada a mudar.
5. Tabelas já existentes evoluem no lugar: `ADD COLUMNS ... AFTER`, `ALTER TABLE ... CLUSTER BY` mais `OPTIMIZE FULL`, e as propriedades. Quando entra uma coluna nova, o `gold_incremental` recalcula todos os meses naquela execução.

Consequências: as perguntas por segmento ficam baratas e o produto over90 fica mais simples. O lado difícil: se a regra do segmento mudar, o histórico precisa de `recalcular_tudo`, e há uma coluna a mais para manter coerente com a dimensão (o teste unitário confere que ela vem da versão certa). O range join não foi usado: nenhuma consulta típica liga intervalos (a versão do cliente é resolvida na escrita, com uma igualdade e um intervalo, por cliente).

Fontes:
- https://docs.databricks.com/aws/en/tables/clustering
- https://docs.databricks.com/aws/en/delta/optimize
- https://docs.databricks.com/aws/en/optimizations/predictive-optimization
- https://docs.databricks.com/aws/en/delta/vacuum
- https://docs.databricks.com/aws/en/delta/deletion-vectors
- https://docs.databricks.com/aws/en/sql/user/queries/query-profile
- https://docs.databricks.com/api/workspace/queryhistory
- https://docs.databricks.com/aws/en/sql/language-manual/parameters/use_cached_result
- https://docs.databricks.com/aws/en/optimizations/aqe
