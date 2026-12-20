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
