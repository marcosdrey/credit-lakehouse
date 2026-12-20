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
