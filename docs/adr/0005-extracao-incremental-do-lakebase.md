# 0005. Extração incremental do Lakebase por `updated_at` + MERGE, e Auto Loader nos arquivos

Status: aceito

Contexto: a Bronze precisa copiar as seis tabelas do core de crédito (Lakebase) e os dois arquivos mensais (CSV no Volume) sem duplicar nada, mesmo quando o job roda duas vezes ou cai no meio. Na Free Edition não há Lakeflow Connect com conectores CDC, e o Change Data Feed do Lakebase exige catálogo em external location, que a Free Edition não tem (ADR 0002, seção 6 do CLAUDE.md).

## Opções para o Lakebase

- **Change Data Feed do Lakebase**: entregaria inserções, atualizações e exclusões prontas. Indisponível na Free Edition.
- **Lakeflow Connect (conector CDC de Postgres)**: gerenciado e com estado próprio. Sem suporte na Free Edition.
- **Cópia completa a cada execução (`overwrite`)**: simples e idempotente, mas relê tudo todo dia. Foi um dos erros do projeto anterior, cresce com o histórico e não diz o que mudou.
- **Extração por marca d'água em `updated_at` + MERGE pela chave primária**: lê só o que mudou, funciona com o catálogo do Lakebase registrado no Unity Catalog e fica idempotente por causa do MERGE. Não enxerga exclusões físicas, e o core de crédito não apaga linhas.

## Decisão (Lakebase)

Marca d'água + MERGE, implementados em `src/credit_lakehouse/ingestion/lakebase_extract.py`:

1. A marca d'água de cada tabela (maior `updated_at` já gravado) fica em `bronze._controle_extracao`.
2. Antes de ler o lote, o código **fixa o limite superior**: `max(updated_at)` das linhas `>= marca d'água`. O lote é o intervalo fechado `[marca d'água, limite]`. Uma linha confirmada no Postgres durante a leitura fica para a próxima execução, em vez de ser pulada.
3. MERGE na Bronze pela chave primária: insere chaves novas e atualiza uma chave só quando `s.updated_at > t.updated_at`. Reler uma linha igual não muda nada, nem o `_ingestao_em`.
4. A marca d'água só avança **depois** do MERGE. Se a execução cair entre os passos 3 e 4, a próxima relê o mesmo intervalo, e o MERGE torna a repetição inofensiva.

Escolhas de detalhe:
- **`>=` e não `>`**: linhas com o mesmo `updated_at` da marca d'água nunca são perdidas. O custo é reler as linhas da fronteira, que o MERGE ignora.
- **Fuso horário**: o core grava `TIMESTAMP` sem fuso (horário simulado). A sessão Spark usa fuso fixo (`UTC`), a marca d'água é guardada como texto e, ao filtrar, é convertida para o **mesmo tipo da coluna de origem**. Assim nunca há conversão de fuso entre uma execução e outra.
- **Transações longas**: num sistema real, uma transação que confirma depois de outra mas com `updated_at` menor poderia ficar abaixo da marca d'água. O gerador confirma um dia simulado por transação, em ordem, e todo `updated_at` de um dia é maior que os do dia anterior. Num sistema real, a solução seria reler uma janela de segurança (`marca d'água − N minutos`), que o MERGE também tornaria inofensiva.
- **Colunas técnicas**: `_ingestao_em` (quando a linha entrou) e `_origem` (`lakebase:<catálogo>.<schema>.<tabela>`).

## Decisão (arquivos)

Auto Loader (`cloudFiles`), em `src/credit_lakehouse/ingestion/autoloader.py`:
- `cloudFiles.schemaLocation` guarda o schema inferido e o histórico dele; o checkpoint guarda quais arquivos já foram lidos. Por isso uma segunda execução não relê nada.
- CSV inferido como texto. As schema hints tipam só as colunas numéricas conhecidas, e as datas continuam texto, porque os dois formatos (regra 12) são problema da Silver.
- `cloudFiles.schemaEvolutionMode = addNewColumns` (o padrão sem schema fixo): quando chega um arquivo com coluna nova, o stream para com `UnknownFieldException` depois de gravar o schema novo. Quem reinicia é o retry da tarefa (`max_retries: 2`), e o Delta recebe a coluna com `mergeSchema`. Reiniciar dentro da própria tarefa foi testado e descartado: o executor de tarefas marca o comando como falho se qualquer stream terminou com erro ("Some streams terminated before this command could finish!"), mesmo com a exceção tratada e com `spark.streams.resetTerminated()`.
- Trigger `availableNow`: processa o que existe e para. No serverless, só ele e o `once` (obsoleto) são aceitos.
- `_arquivo_origem` vem de `_metadata.file_path`.

## Consequências

- Mais fácil: rodar duas vezes, reparar uma execução ou cair no meio não duplica nada (provado pelo teste de aceite da etapa 1); a Bronze diz quando e de onde veio cada linha; o custo de cada execução é proporcional ao que mudou.
- Mais difícil: a execução que recebe uma coluna nova tem uma tentativa de `ingerir_arquivos` marcada como falha antes do retry dar certo (comportamento esperado, explicado no log); exclusões no Postgres não chegam à Bronze, o que não acontece neste domínio; a correção depende de `updated_at` ser sempre atualizado (o gerador garante isso, e um sistema real precisaria de trigger no banco); há uma tabela de controle para manter.

## O que foi confirmado na prática (não achei na doc)

- O `MERGE INTO` pelo `spark.sql` devolve as colunas `num_inserted_rows` e `num_updated_rows`, que o código grava na tabela de controle. Funcionou no serverless em 20/12/2026.
- O `jobs.run_now(..., only=[...])` da SDK roda só algumas tarefas do job. O teste de aceite usa isso para repetir só a ingestão.
- Um schema Postgres novo (`tmp_*`) apareceu no catálogo `credit_core_dev` logo na primeira leitura, apesar de a doc avisar que objetos novos "podem não aparecer imediatamente".

## Fontes

- https://docs.databricks.com/aws/en/oltp/projects/register-uc
- https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into
- https://docs.databricks.com/aws/en/delta/merge
- https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema
- https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options
- https://docs.databricks.com/aws/en/ingestion/file-metadata-column
- https://docs.databricks.com/aws/en/compute/serverless/limitations
- https://docs.databricks.com/aws/en/structured-streaming/triggers
- https://docs.databricks.com/aws/en/dev-tools/sdk-python#manage-files-in-unity-catalog-volumes
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
