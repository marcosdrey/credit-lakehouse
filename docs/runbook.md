# Runbook do credit-lakehouse

Cada entrada: sintoma → onde olhar → causa → correção.

## CI falha em "Set up job" com `Unable to resolve action astral-sh/setup-uv@v10`

- **Onde olhar:** log do passo "Set up job" no GitHub Actions.
- **Causa:** o `setup-uv` não publica tag de versão maior flutuante (`v10`), só versões completas.
- **Correção:** fixar a versão completa (`astral-sh/setup-uv@v10.4.2`). Ver em `gh release list -R astral-sh/setup-uv`.

## Tarefa `ddl` do gerador falha com `InsufficientPrivilege: must be owner of table clientes`

- **Onde olhar:** saída da tarefa `ddl` no job `credit-generator` (ou no log do CD, passo "Run the generator job end to end").
- **Causa:** no Postgres, `CREATE INDEX` exige ser dono da tabela, mesmo com `IF NOT EXISTS`. O schema foi criado por outra identidade (por exemplo, um deploy local do Marcos), e o service principal do CI só tem permissão de escrita (papel `databricks_superuser`), não de dono.
- **Correção:** `generator/lakebase.py` cria cada índice só quando `to_regclass` mostra que ele não existe. Assim o DDL não tenta recriar o que já existe.

## Tarefa `ingerir_arquivos` falha com `Some streams terminated before this command could finish!` e passa no retry

- **Onde olhar:** saída da 1ª tentativa de `ingerir_arquivos` no job `credit-lakehouse-daily`. O log mostra `new column detected; the schema location was updated...` e um `UnknownFieldException` no trace.
- **Causa:** um arquivo mensal chegou com uma coluna nova (por exemplo, `limite_credito_mercado` no `scr_mercado_mensal` a partir de 2024-03). Com `addNewColumns`, o Auto Loader grava o schema novo e para o stream de propósito. O executor de tarefas marca a tentativa como falha.
- **Correção:** nenhuma. É o comportamento esperado: o retry da tarefa (`max_retries: 2`) retoma com o schema novo, e a execução do job termina com sucesso. Se as três tentativas falharem, o problema é outro: leia o erro da última tentativa. Ver ADR 0005.

## Criar Volume falha com `Cannot create 1 Volume(s) in Metastore ... (estimated count: N, limit: 50)`

- **Onde olhar:** setup dos testes de aceite (`Disposable.create`) ou o `bundle deploy`.
- **Causa:** a Free Edition permite no máximo **50 Volumes no metastore inteiro**, somando todos os catálogos da conta, inclusive os de outros projetos. Volumes apagados há pouco ainda podem entrar na contagem estimada por alguns minutos.
- **Correção:** os testes de aceite não criam Volumes: usam subpastas `_tests/<nome>` dentro dos Volumes do bundle. Volumes apagados continuam contando por um tempo, então apagar não libera a vaga na hora. Se o limite for atingido mesmo assim, liste os Volumes (`w.volumes.list` por catálogo e schema) e peça ao dono para apagar os que não usa mais. Nunca apague Volumes de outros projetos sem autorização.

## Pipeline Silver falha com `Graph is not topologically sorted. There is a cycle between ...`

- **Onde olhar:** event log do pipeline (aba do update na interface, ou `w.pipelines.list_pipeline_events`), evento `update_progress` com nível `ERROR`.
- **Causa:** a configuração `credit.bronze_schema` aponta para o mesmo schema em que o pipeline publica a Silver. Então `silver.propostas` lê `bronze.propostas`, que é a própria tabela.
- **Correção:** Bronze e Silver em schemas diferentes. Os testes usam dois schemas descartáveis (`tests/pipeline_copy.py`); o bundle usa `bronze` e `silver` de `resources/catalog.yml`.

## Pipeline Silver falha com `Py4JSecurityException: Method ... is not whitelisted`

- **Onde olhar:** event log do pipeline, exceção do flow citado em `Failed to analyze flow ...`.
- **Causa:** dentro de um pipeline, só uma lista fechada de métodos do py4j pode ser chamada. `spark.catalog.tableExists` não está nela (visto em 2026-12-20).
- **Correção:** não consultar o catálogo no código do pipeline. Para uma fonte que pode não existir ainda, tente ler e capture `AnalysisException` (`bronze_file` em `src/pipelines/silver.py`).

## Pipeline Silver falha no stream de uma tabela Bronze com erro de "update/delete" na fonte

- **Onde olhar:** event log do pipeline, flow de uma tabela do Lakebase (`clientes_validados`, `auto_cdc_*`).
- **Causa:** a tabela Bronze está sem Change Data Feed (por exemplo, recriada à mão), e o pipeline a lê com `readChangeFeed`. Ou o CDF da versão de onde o stream parou já saiu da retenção.
- **Correção:** a extração liga o CDF sozinha na próxima execução (`enable_change_data_feed`). Se o ponto de leitura se perdeu, rode um full refresh das tabelas afetadas (`databricks pipelines start-update <id> --full-refresh-selection <tabela>`). O AUTO CDC reconstrói a Silver a partir da Bronze, mas o histórico da `dim_cliente` passa a começar na versão atual de cada cliente. Ver ADR 0007.
