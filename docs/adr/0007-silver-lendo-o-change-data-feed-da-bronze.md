# 0007. Silver lendo o Change Data Feed da Bronze, com AUTO CDC (SCD 1 e SCD 2)

Status: aceito

Contexto: as tabelas Bronze do Lakebase são atualizadas por MERGE (ADR 0005). A Silver precisa aplicar essas mudanças de forma incremental: a última versão de cada linha nas tabelas Silver e o histórico de renda, segmento e agência na `dim_cliente` (SCD tipo 2). Um stream comum sobre uma tabela Delta que recebe UPDATE ou MERGE **falha** na primeira atualização (doc de Structured Streaming com Delta).

## Opções

- **Stream com `skipChangeCommits`**: a doc recomenda para "a maioria das cargas que não usam change data feed". Só que ele ignora os commits que alteram linhas, e quase toda mudança de cadastro chega à Bronze como UPDATE do MERGE. Perderíamos justamente a mudança de renda que o "Pronto quando" pede.
- **Materialized view sobre a Bronze**: o motor recalcula o resultado (de forma incremental quando consegue). Mas o SCD tipo 2 precisa de **histórico de mudanças**, e uma MV só vê o estado atual: a versão antiga se perde.
- **Change Data Feed (CDF) da Bronze + AUTO CDC** (escolhida): a doc de streaming com Delta aponta o CDF como o caminho recomendado para todos os tipos de mudança. O CDF entrega cada INSERT e cada UPDATE como linhas (`_change_type`), e o AUTO CDC aplica essas linhas por chave, na ordem de `sequence_by`.
- **Ler o Postgres direto no pipeline**: misturaria extração e transformação e repetiria a marca d'água da etapa 1. Descartada.

## Decisão

1. A extração (`lakebase_extract.enable_change_data_feed`) liga `delta.enableChangeDataFeed = true` em cada tabela Bronze do Lakebase. O `ALTER` só roda quando a propriedade falta, para não criar um commit vazio a cada execução. Usamos o CDF no **modo legado** (pela propriedade), que funciona em qualquer runtime. O modo automático (Runtime 19+, com row tracking) não foi testado.
2. No pipeline, `changes(tabela)` lê `readStream.option("readChangeFeed", "true")`, fica só com `insert` e `update_postimage` (a imagem nova da linha; a `update_preimage` é a antiga) e descarta as colunas `_change_type`, `_commit_version` e `_commit_timestamp`. Sem `startingVersion`, a primeira execução recebe a tabela inteira como `insert` e depois segue os commits.
3. `create_auto_cdc_flow` aplica as mudanças:
   - nas tabelas Silver (`clientes`, `propostas`, `contratos`, `parcelas`, `pagamentos`, `eventos_cobranca`): `stored_as_scd_type=1`, chave primária do core, `sequence_by=updated_at`;
   - na `gold.dim_cliente`: `stored_as_scd_type=2`, `track_history_column_list=["renda_mensal", "segmento", "agencia"]`. Uma mudança em outra coluna (nome, documento) atualiza a versão vigente sem abrir uma nova.
4. Arquivos mensais (Auto Loader, só inserções): materialized views. A deduplicação precisa ver o mês inteiro, e o volume é pequeno.
5. Um pipeline só, publicando em dois schemas pelo nome qualificado (`catálogo.schema.tabela`): Silver no schema `silver` e a `dim_cliente` no schema `gold`, onde ficará a estrela da etapa 3. Os schemas chegam por `configuration` (`credit.*`), o que permite aos testes rodar uma cópia do pipeline num schema descartável.
6. O pipeline importa `credit_lakehouse.silver` porque o `root_path` (`src/`) entra no `sys.path`. Isso foi testado no deploy de dev em 2026-12-20.

## Consequências

- Mais fácil: a mudança de renda vira uma nova versão sem código de MERGE escrito à mão. Mudanças fora de ordem se resolvem pelo `sequence_by` (testado em `tests/integration/test_silver_pipeline.py`). Reexecutar sem mudanças não abre versão nenhuma.
- Mais difícil: o CDF guarda as mudanças só pelo período de retenção da tabela. Se o pipeline ficar parado mais que isso, o stream perde o ponto de leitura e precisa de um full refresh. Por isso o job diário roda o pipeline logo depois da ingestão.
- Exclusões físicas no core não são propagadas (a extração da etapa 1 não as enxerga, e o core não apaga linhas). Se isso mudar, o caminho é `apply_as_deletes` com o `_change_type = 'delete'`.
- O join de pagamentos com contratos é stream-static e lê a Bronze. A ingestão extrai `contratos` antes de `pagamentos` (`TABLE_ORDER`), então o contrato de um pagamento válido já está lá quando o pagamento é processado.

## Fontes

- https://docs.databricks.com/aws/en/delta/delta-change-data-feed
- https://docs.databricks.com/aws/en/structured-streaming/delta-lake (UPDATE/MERGE quebram o stream; `skipChangeCommits`)
- https://docs.databricks.com/aws/en/ldp/cdc
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes (`create_auto_cdc_flow`)
- https://docs.databricks.com/aws/en/ldp/target-schema (publicar em mais de um schema)
- https://docs.databricks.com/aws/en/dev-tools/bundles/resources (recurso `pipelines`)
