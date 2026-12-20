# Etapa 1 — Ingestão

## Em uma frase

A etapa 1 faz o core de crédito fictício ganhar vida e copia esse movimento para a camada Bronze. O gerador agora tem pagamentos, atrasos, renegociações, cobrança, mudanças cadastrais, sazonalidade e sujeira proposital (regras 7 a 12), e deixa dois arquivos CSV no Volume a cada fechamento de mês. A ingestão lê o Lakebase de forma incremental e os arquivos com Auto Loader, e pode rodar quantas vezes for preciso sem duplicar nenhuma linha.

## O desenho

```mermaid
flowchart LR
    subgraph Job["Lakeflow Job credit-lakehouse-daily (serverless)"]
        DDL[ddl] --> SIM[simular]
        SIM --> EXT[extrair_lakebase]
        SIM --> AL[ingerir_arquivos]
    end

    subgraph Lakebase["Lakebase, branch dev"]
        T[(clientes · propostas · contratos<br/>parcelas · pagamentos · eventos_cobranca)]
    end
    UC[catálogo UC credit_core_dev<br/>somente leitura]
    VOL[/Volume landing/arquivos<br/>bureau_mensal/*.csv<br/>scr_mercado_mensal/*.csv/]

    subgraph Bronze["schema bronze (credit_dev)"]
        B1[(6 tabelas do core<br/>+ _ingestao_em, _origem)]
        B2[(bureau_mensal<br/>scr_mercado_mensal<br/>+ _arquivo_origem)]
        CTRL[(_controle_extracao<br/>marca d'água por tabela)]
        CK[/Volume autoloader<br/>schema + checkpoint/]
    end

    SIM -->|1 transação por dia| T
    SIM -->|fechamento do mês| VOL
    T -. registrado .-> UC
    UC -->|updated_at >= marca d'água| EXT
    EXT -->|MERGE pela chave| B1
    EXT -->|só depois do MERGE| CTRL
    VOL -->|cloudFiles availableNow| AL
    AL --> B2
    AL <--> CK
```

As duas ingestões rodam **em paralelo**, porque uma não depende da outra. As duas dependem de `simular`, porque só faz sentido ingerir depois que o dia simulado terminou.

## Os conceitos

### Idempotência

**O que é.** Uma operação é idempotente quando rodá-la uma vez ou várias vezes dá o mesmo resultado. Em dados, isso significa que reexecutar uma carga não muda a tabela de destino se não houve nada novo na origem.

**Por que importa.** Jobs falham: um timeout, uma cota estourada, um nó que some. O jeito normal de se recuperar é reexecutar (o job tem `max_retries: 2` em cada tarefa, e a interface permite "reparar" uma execução). Se a carga não for idempotente, cada reexecução vira dado duplicado.

**Exemplo concreto do que dá errado sem ela.** Suponha uma extração ingênua que faz `append` de tudo o que mudou "desde ontem":

```python
# NÃO faça assim
novos = spark.table("credit_core_dev.credit_core.pagamentos").where(
    "updated_at >= current_date() - 1"
)
novos.write.mode("append").saveAsTable("credit_dev.bronze.pagamentos")
```

Na segunda-feira o job roda, grava 72 pagamentos e cai na tarefa seguinte. O operador clica em "reparar", e a tarefa roda de novo: os mesmos 72 pagamentos entram outra vez. Agora a Bronze tem 144 linhas para 72 pagamentos, e a carteira calculada na Gold mostra o dobro do valor recebido. Ninguém percebe até a reconciliação da etapa 3.

**Onde aparece no projeto.** Em três lugares:
- o gerador grava cada dia simulado numa transação e com `INSERT ... ON CONFLICT DO UPDATE` (`generator/lakebase.py`, função `run`);
- a extração do Lakebase usa MERGE pela chave primária (`src/credit_lakehouse/ingestion/lakebase_extract.py:42-55`);
- o Auto Loader guarda num checkpoint quais arquivos já leu (`src/credit_lakehouse/ingestion/autoloader.py:48-68`).

### Transações ACID e o log do Delta

**O que é.** Toda tabela da Bronze é uma tabela Delta. Cada escrita (um `MERGE`, um `INSERT`) vira uma nova versão registrada num log de transações (`_delta_log`). A escrita é **atômica**: ou a versão inteira entra, ou nada entra. Quem lê nunca vê uma escrita pela metade.

**Por que importa aqui.** É isso que torna seguro o passo "MERGE e depois avança a marca d'água". Se o job cair no meio do MERGE, a versão não é confirmada e a tabela continua como estava.

**Doc:** https://docs.databricks.com/aws/en/delta/

### MERGE (upsert)

**O que é.** `MERGE INTO destino USING origem ON <chave>` compara cada linha da origem com o destino pela chave e decide: se a chave já existe (`WHEN MATCHED`), atualiza; se não existe (`WHEN NOT MATCHED`), insere. É o "upsert" do SQL.

**Exemplo mínimo em PySpark:**

```python
lote.createOrReplaceTempView("lote")
spark.sql("""
    MERGE INTO credit_dev.bronze.clientes AS t
    USING lote AS s
    ON t.cliente_id = s.cliente_id
    WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

`UPDATE SET *` e `INSERT *` copiam todas as colunas com o mesmo nome. A condição extra `AND s.updated_at > t.updated_at` diz: só atualize se a versão que chegou for **mais nova** que a que já está lá. Se chegar a mesma linha de novo, nada acontece.

**Onde aparece:** `lakebase_extract.py:42-55` (`merge_statement`).
**Doc:** https://docs.databricks.com/aws/en/delta/merge · https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into

### Extração incremental por marca d'água

**O que é.** Em vez de copiar a tabela inteira todo dia, guarda-se o maior `updated_at` já copiado (a **marca d'água**). Na próxima execução, lê-se só o que tem `updated_at >= marca d'água`. É um padrão de mercado; não há uma página única na doc da Databricks sobre ele.

**Por que `updated_at`.** Toda tabela do core tem `updated_at`, e o gerador o atualiza em toda mudança (um pagamento muda a parcela de `ATRASADA` para `PAGA` e muda o `updated_at` dela). Na Free Edition, o Change Data Feed do Lakebase e os conectores CDC do Lakeflow Connect não estão disponíveis (ADR 0005), então esse é o caminho.

**Onde aparece:** `lakebase_extract.py:82-137` (explicado linha a linha abaixo) e a tabela `bronze._controle_extracao`.

### Catálogo do Lakebase no Unity Catalog

**O que é.** Na etapa 0, o banco `databricks_postgres` da branch `dev` do Lakebase foi registrado como o catálogo `credit_core_dev`. Esse catálogo é **somente leitura** e espelha os schemas e as tabelas do Postgres. Uma consulta como `spark.table("credit_core_dev.credit_core.clientes")` roda no compute do Lakebase, e os filtros (`WHERE updated_at >= ...`) são enviados ao Postgres.

**Detalhe que apareceu nesta etapa.** A doc avisa que objetos novos "podem não aparecer imediatamente". Nos testes, um schema `tmp_*` recém-criado já apareceu na primeira leitura. Ficou registrado no ADR 0005 como confirmado na prática.

**Doc:** https://docs.databricks.com/aws/en/oltp/projects/register-uc

### Volume do Unity Catalog como landing zone

**O que é.** Um Volume é uma pasta governada pelo Unity Catalog, para arquivos que não são tabelas. O caminho tem a forma `/Volumes/<catálogo>/<schema>/<volume>/...`. Nesta etapa, o bundle declara dois Volumes (`resources/catalog.yml`):
- `landing/arquivos`, onde o gerador deixa os CSV (a "zona de pouso", com os arquivos exatamente como chegaram);
- `bronze/autoloader`, onde o Auto Loader guarda o schema inferido e o checkpoint.

O gerador grava nele pela Files API da SDK (`w.files.upload`), que funciona igual dentro do job e na máquina local (`generator/main.py`, função `volume_writer`).

**Doc:** https://docs.databricks.com/aws/en/dev-tools/sdk-python#manage-files-in-unity-catalog-volumes

### Auto Loader: `schemaLocation`, checkpoint e schema hints

**O que é.** Auto Loader é a fonte de streaming `cloudFiles`: ele descobre arquivos novos numa pasta e lê cada um **uma única vez**.

- **Checkpoint** (`checkpointLocation`): é a memória do stream. Ali fica a lista dos arquivos já processados e até onde o stream chegou. Por isso, rodar duas vezes não relê nada: na segunda, o checkpoint diz que `bureau_mensal_2024-02.csv` já foi lido, e não há trabalho a fazer.
- **`schemaLocation`**: é onde o Auto Loader guarda o schema que ele inferiu, e o histórico das mudanças. Na próxima execução, ele não precisa inferir de novo; usa o que está guardado e só acrescenta o que for novo.
- **Schema hints** (`cloudFiles.schemaHints`): em CSV, tudo é inferido como texto. A hint diz "esta coluna é `INT`, esta é `DECIMAL(14,2)`". As datas ficam como texto de propósito: o `bureau_mensal` traz datas em dois formatos (regra 12), e quem resolve isso é a Silver.

**Onde aparece:** `autoloader.py:29-46` (hints) e `48-68` (o stream).
**Doc:** https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema

### Trigger `availableNow` versus streaming contínuo

**O que é.** Um stream do Structured Streaming pode rodar para sempre, verificando a pasta a cada N segundos (`processingTime`), ou pode processar **tudo o que existe agora e parar** (`availableNow`).

| | Contínuo (`processingTime`) | `availableNow` |
|---|---|---|
| Fica ligado | sempre | só até acabar o que existe |
| Custo | compute ligado 24 h | compute só durante a execução |
| Latência | segundos | a do agendamento (aqui, um dia) |
| Serverless | **não suportado** | suportado |

Os arquivos chegam uma vez por mês, e o job roda uma vez por dia. Não faz sentido deixar compute ligado esperando. E, no serverless, só `availableNow` e o obsoleto `once` são aceitos; outros triggers dão erro `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`.

Um ponto que confunde: mesmo com `availableNow`, o código é de **streaming** (`readStream`/`writeStream`). O que muda é que ele termina. Você ganha o checkpoint (não relê arquivos) sem pagar por compute ocioso.

**Doc:** https://docs.databricks.com/aws/en/structured-streaming/triggers · https://docs.databricks.com/aws/en/compute/serverless/limitations

### Evolução de schema e `_rescued_data`

**Evolução de schema** é o que acontece quando um arquivo novo traz uma coluna que o schema guardado não tem. Com `cloudFiles.schemaEvolutionMode = addNewColumns` (o padrão quando não se fixa um schema):

1. O Auto Loader encontra a coluna nova (`limite_credito_mercado`, que o gerador acrescenta no `scr_mercado_mensal` a partir de março de 2024).
2. Ele grava o schema novo no `schemaLocation` e **para o stream de propósito**, com `UnknownFieldException`.
3. Ao reiniciar, o stream já usa o schema novo, e a tabela Delta ganha a coluna (por causa do `mergeSchema`).

Quem reinicia é o **retry da tarefa** no job (`max_retries: 2` em `resources/daily.job.yml`). Na prática, a execução que recebe o arquivo de março fica assim: a 1ª tentativa de `ingerir_arquivos` falha com `UnknownFieldException` depois de gravar o schema novo, e a 2ª tentativa ingere o arquivo com a coluna nova. A execução do job termina com sucesso.

A primeira versão do código tentava reiniciar o stream dentro da própria tarefa, para a tentativa não falhar. Não adianta: o executor de tarefas do Databricks marca o comando como falho sempre que algum stream termina com erro ("Some streams terminated before this command could finish!"), mesmo que o código trate a exceção e o reinício dê certo. Nem `spark.streams.resetTerminated()` evitou isso. Então o código só explica no log por que falhou e deixa o retry fazer o trabalho (ver "O que deu errado").

O resultado na Bronze: as linhas de fevereiro ficam com `limite_credito_mercado` nulo, e as de março vêm preenchidas.

**`_rescued_data`** é uma coluna que o Auto Loader acrescenta sozinho. Quando um valor não cabe no schema, ele não é perdido nem derruba a carga: vai para essa coluna, em JSON. Por exemplo: uma coluna com hint `INT` recebe `"abc"`, ou chega uma coluna com outra grafia de maiúsculas. Na Silver, uma linha com `_rescued_data` não nulo é candidata à quarentena. Nos testes desta etapa, ela ficou nula em todas as linhas, porque as hints batem com o que o gerador escreve.

**Doc:** https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema · https://docs.databricks.com/aws/en/data-engineering/schema-evolution

### Coluna de metadados do arquivo (`_metadata`)

Toda leitura de arquivos tem uma coluna oculta `_metadata`, um STRUCT com `file_path`, `file_name`, `file_size` e `file_modification_time`. A Bronze guarda `_metadata.file_path` como `_arquivo_origem`, para saber de qual arquivo veio cada linha.

**Doc:** https://docs.databricks.com/aws/en/ingestion/file-metadata-column

## Como o código funciona

### 1. A extração com marca d'água (`src/credit_lakehouse/ingestion/lakebase_extract.py:97-137`)

```python
df = spark.table(source)
ts_type = df.schema[WATERMARK_COLUMN].dataType
```
Abre a tabela do Lakebase pelo catálogo do UC. Nada é lido ainda, porque o Spark é preguiçoso. `ts_type` é o tipo da coluna `updated_at` na origem; ele é usado logo abaixo.

```python
if not spark.catalog.tableExists(f"{target_catalog}.{target_schema}.{table}"):
    (
        df.limit(0)
        .withColumn("_ingestao_em", F.current_timestamp())
        .withColumn("_origem", F.lit(""))
        .write.saveAsTable(target)
    )
```
Na primeira execução, cria a tabela Bronze vazia, com as colunas da origem e as duas colunas técnicas. `limit(0)` pega só o schema. Assim a tabela existe mesmo antes da primeira linha (por exemplo, `eventos_cobranca` nos primeiros dias simulados).

```python
previous = read_watermark(spark, control, table)
if previous is not None:
    df = df.where(F.col(WATERMARK_COLUMN) >= F.lit(previous).cast(ts_type))
```
Lê a marca d'água guardada (um texto como `2024-03-01 17:30:50`) e filtra `updated_at >= marca`. O `.cast(ts_type)` converte o texto para o **mesmo tipo** da coluna, para não haver conversão de fuso. É `>=` e não `>` para não perder linhas que tenham exatamente o mesmo `updated_at` da marca.

```python
upper = df.agg(F.max(WATERMARK_COLUMN).cast("string").alias("m")).first()["m"]
if upper is None:
    return ExtractResult(table, previous, previous, 0, 0)
```
Fixa o **limite superior** do lote antes de ler os dados. Por quê: se o gerador confirmar um dia novo enquanto a extração roda, essas linhas ficam acima de `upper` e entram na próxima execução. Se o limite fosse calculado depois, a marca d'água poderia passar por cima de linhas que não foram copiadas. Se não há nada novo, a função termina aqui.

```python
batch = (
    df.where(F.col(WATERMARK_COLUMN) <= F.lit(upper).cast(ts_type))
    .withColumn("_ingestao_em", F.current_timestamp())
    .withColumn("_origem", F.lit(f"lakebase:{source_catalog}.{source_schema}.{table}"))
)
```
O lote é o intervalo fechado `[marca, upper]`, mais as colunas técnicas.

```python
batch.createOrReplaceTempView("_lote")
metrics = spark.sql(merge_statement(target, "_lote", keys)).first()
```
MERGE pela chave primária (as chaves vêm de `generator.simulate.PRIMARY_KEYS`, a mesma fonte que o gerador usa). O comando devolve uma linha com as contagens, e o código guarda `num_inserted_rows` e `num_updated_rows`.

```python
spark.sql(
    "SELECT :tabela AS tabela, :marca AS marca_dagua, ...", args={...}
).createOrReplaceTempView("_nova_marca")
spark.sql(watermark_merge(control))
```
Só agora a marca d'água avança, com outro MERGE na tabela de controle. Os valores entram como parâmetros (`:tabela`, `:marca`), nunca colados na string, o que evita SQL injection.

**O ponto central:** se o job cair entre o MERGE e a última linha, a marca d'água fica onde estava. A próxima execução lê de novo o mesmo intervalo, e o MERGE não insere nada, porque as chaves já existem. Também não atualiza nada, porque `s.updated_at > t.updated_at` é falso para linhas iguais. O teste de aceite simula exatamente essa queda.

### 2. O stream do Auto Loader (`src/credit_lakehouse/ingestion/autoloader.py:48-81`)

```python
spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
```
Fonte Auto Loader para CSV com cabeçalho.

```python
    .option("cloudFiles.schemaLocation", f"{state_path}/schema")
    .option("cloudFiles.schemaHints", source.schema_hints)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
```
Onde guardar o schema inferido, os tipos das colunas conhecidas e o modo de evolução, explicados acima.

```python
    .load(input_path)
    .select("*", F.col("_metadata.file_path").alias("_arquivo_origem"),
            F.current_timestamp().alias("_ingestao_em"))
```
Lê a pasta (`.../landing/scr_mercado_mensal/`) e acrescenta de onde veio e quando entrou.

```python
    .writeStream.option("checkpointLocation", f"{state_path}/checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target)
```
Grava numa tabela Delta, com checkpoint próprio por fonte, deixando a tabela ganhar colunas novas, e para quando acabar o que existe.

```python
try:
    _start(spark, source, input_path, state_path, target).awaitTermination()
except Exception as error:
    if is_schema_change(error):
        print(f"{source.name}: new column detected; ... the task retry will resume ...")
    raise
```
`awaitTermination()` espera o stream terminar. Se ele parou por causa da coluna nova (`UnknownFieldException`), o código escreve no log que isso é esperado e deixa a exceção subir. A tarefa falha, e o retry do job a executa de novo, já com o schema novo. Qualquer outro erro sobe do mesmo jeito.

Antes de começar, `has_files` confere se a pasta tem algum arquivo, porque o Auto Loader não consegue inferir schema de uma pasta vazia. No começo da simulação, antes do primeiro fechamento de mês, a tarefa simplesmente diz "no files yet".

### 3. O gerador com estado (`generator/simulate.py:272-345` e `570-628`)

Na etapa 0, cada dia simulado só criava propostas e contratos. Agora, cada contrato ativo vive: tem parcelas que vencem, são pagas, atrasam ou são renegociadas. Isso exige **estado**: o gerador precisa saber quais contratos estão ativos e em que pé está cada parcela.

O truque para continuar determinístico é que o **plano de pagamento** de cada parcela é uma função pura do contrato (`plan_payments`):

```python
rng = make_rng(seed, "plano_pagamento", key=f"{contrato_id}|{numero}")
if rng.random() < p_late:
    delay = rules.draw_delay(rng)  # 1-30, 31-60, 61-90 dias, ou None (default)
    ...
    pay = due + timedelta(days=delay)
else:
    pay = due - timedelta(days=rng.randint(0, rules.EARLY_PAYMENT_MAX_DAYS))
```
Cada parcela tem seu próprio gerador aleatório, com uma chave que depende só de `(seed, contrato, número da parcela)`. Com a mesma seed, a mesma parcela atrasa os mesmos dias, não importa em que dia o gerador rodou nem quantas vezes.

```python
if last_pay is not None and pay < last_pay:
    pay = last_pay
```
Um cliente que voltou a pagar quita as parcelas em ordem: a parcela 4 nunca é paga antes da 3.

```python
posted = pay + timedelta(days=dirt.late_posting_lag(seed, key, pay))
```
Regra 12: alguns pagamentos feitos nos últimos dias do mês só **chegam ao core** no mês seguinte. O plano guarda as duas datas: quando o cliente pagou de verdade (`pay_date`) e quando o core ficou sabendo (`posted_on`).

Como o plano é recalculável, o estado inteiro pode ser **reconstruído a partir das tabelas** (`state_from_tables`). O job roda um dia por execução: lê clientes, contratos ativos e parcelas do Lakebase (`lakebase.load_state`), simula o dia e grava. O teste `test_rebuilding_the_state_from_the_tables_changes_nothing` prova que parar e recomeçar dá exatamente o mesmo resultado que uma execução longa. O teste de aceite prova o mesmo contra o Lakebase de verdade (três execuções de 5 + 1 + 31 dias, comparadas com 37 dias em memória).

A ordem de cada dia simulado (`simulate_day`):
1. mudanças cadastrais (regra 10);
2. vida dos contratos ativos (`_advance_contracts`): lança os pagamentos que chegam hoje, marca como `ATRASADA` o que venceu sem pagamento, gera eventos de cobrança, renegocia (regra 8) e liquida o que foi pago por inteiro;
3. propostas novas (regras 2 a 6, com a sazonalidade da regra 11 e o score já descontando o atraso de hoje);
4. pagamento órfão (regra 12);
5. no último dia do mês, os dois arquivos.

## As regras 7 a 12 do gerador

| Regra | O que o gerador faz | Onde |
|---|---|---|
| 7. Pagamento | Chance de atraso por produto (consignado 0,4%, crédito pessoal 9%), multiplicada por um fator que sobe quando o score cai. Atraso em faixas: 1–30 (55%), 31–60 (20%), 61–90 (10%) ou default (15%), em que o cliente para de pagar | `rules.late_probability`, `rules.draw_delay`, `simulate.plan_payments` |
| 8. Renegociação | Contrato que chega a 60 dias de atraso tem 40% de chance de virar um contrato novo (`CR...`), com `contrato_origem_id` apontando para o original, valor igual às parcelas vencidas mais o principal a vencer, e prazo = parcelas restantes + 12 (máximo 120). O original fica `RENEGOCIADO`, e as parcelas abertas dele ficam `RENEGOCIADA` | `simulate._renegotiate` |
| 9. Estágio de risco | Estágio 1 até 30 dias, 2 de 31 a 90, 3 acima de 90. No gerador, decide o canal da cobrança (SMS no estágio 1, telefone e WhatsApp no 2, carta e assessoria no 3). A Gold recalcula o estágio a partir das parcelas | `rules.risk_stage` |
| 10. Mudança cadastral | Cerca de 2% dos clientes por mês mudam renda (80%, às vezes junto com a agência) ou só a agência. O segmento é recalculado da renda | `simulate._registration_changes` |
| 11. Sazonalidade | Taxa de propostas × 1,4 em dezembro e × 0,7 em janeiro | `rules.seasonality_factor` |
| 12. Sujeira | Ver a tabela abaixo | `generator/dirt.py` |

A **sujeira proposital** (regra 12) não é tratada na Bronze. A Bronze guarda tudo como chegou, e a Silver (etapa 2) limpa:

| Sujeira | Onde | Quanto | Tratamento na Silver |
|---|---|---|---|
| CPF/CNPJ com e sem máscara | `clientes` | 30% formatados (`123.456.789-09`) | padronizar só dígitos e validar o dígito verificador |
| Data em dois formatos | `bureau_mensal.data_referencia` | 30% `dd/mm/aaaa`, 0,5% inválidas (dia 32) | converter os dois formatos; o que falhar vai para quarentena |
| Linha duplicada | os dois arquivos | 1% dos clientes | remover duplicatas pela chave natural (cliente + mês) |
| Pagamento lançado depois do fechamento | `pagamentos` | 25% dos pagamentos dos 3 últimos dias do mês | reprocessar o mês afetado com MERGE |
| Pagamento sem contrato | `pagamentos` | cerca de 15% dos dias têm um (`PG-ORFAO-...`) | quarentena e alerta |
| Coluna nova | `scr_mercado_mensal` | `limite_credito_mercado` a partir de 2024-03 | evolução de schema no Auto Loader (já nesta etapa) |

Toda decisão de sujeira usa um gerador aleatório com chave própria, então a mesma seed suja sempre as mesmas linhas. Os testes sabem exatamente o que esperar.

**Os arquivos mensais** usam a data **real** de pagamento, e o core usa a data em que o pagamento foi lançado. Por isso, no fechamento de janeiro, a carteira do `scr_mercado_mensal` é menor que a do core exatamente pelo valor dos pagamentos feitos e ainda não lançados. O teste `test_scr_difference_is_explained_by_late_posted_payments` prova isso, e é a diferença que a reconciliação da etapa 3 vai precisar explicar.

## As decisões

| Decisão | Alternativas | Escolha e motivo | ADR |
|---|---|---|---|
| Como ler o Lakebase | CDF do Lakebase; Lakeflow Connect; cópia completa | Marca d'água em `updated_at` + MERGE: as duas primeiras não existem na Free Edition, e a cópia completa relê tudo e foi um erro do projeto anterior | [0005](../adr/0005-extracao-incremental-do-lakebase.md) |
| `>=` ou `>` na marca d'água | `>` lê menos | `>=` + MERGE: nunca perde linhas com o mesmo `updated_at`, e reler a fronteira não custa nada | 0005 |
| Quando avançar a marca d'água | antes ou junto do MERGE | Depois: uma queda no meio só causa releitura, nunca perda | 0005 |
| Evolução de schema | `rescue` (coluna nova vai para `_rescued_data`); `failOnNewColumns` | `addNewColumns` com reinício pelo retry da tarefa: a coluna vira uma coluna de verdade na Bronze | 0005 |
| Um job ou vários | um job por camada | Um job (`credit-lakehouse-daily`) com tarefas dependentes; o job do gerador foi renomeado e ganhou as tarefas de ingestão. Camadas em jobs separados foram um erro do projeto anterior | — |
| Estado do gerador | guardar o plano de pagamento numa tabela | Recalcular: o plano é uma função pura do contrato, então o Lakebase guarda só o que um core real guardaria | — |

## O que deu errado e como foi resolvido

- **A tabela `eventos_cobranca` não era criada.** Na primeira execução de teste (4 dias perto do fim de fevereiro), nenhum contrato atrasou o suficiente para gerar cobrança. A extração saía antes de criar a tabela Bronze. Correção: a tabela é criada vazia logo no início (`lakebase_extract.py:99-106`).
- **Os dois arquivos chegaram juntos, então a evolução de schema não foi exercitada.** Com fevereiro e março na pasta ao mesmo tempo, a inferência inicial já viu a coluna nova. O teste de aceite foi desenhado para entregar fevereiro numa execução e março em outra, e assim forçar a parada e o reinício.
- **Coluna nova derrubava a tentativa, mesmo com o reinício tratado no código.** No teste de aceite, a execução de março teve a 1ª tentativa de `ingerir_arquivos` marcada como `FAILED` com "Some streams terminated before this command could finish!", embora o log mostrasse o reinício e a ingestão completos. O executor de tarefas olha se algum stream terminou com erro durante o comando, e não se o código tratou o erro. Tentei também `spark.streams.resetTerminated()`, sem efeito. Solução: seguir o comportamento descrito na doc (o stream para, e reiniciar retoma com o schema novo) e deixar o reinício com o retry da tarefa. A execução do job termina com sucesso, e o alerta de falha da etapa 3, que olha a execução e não a tentativa, não dispara.
- **Limite de 50 Volumes no metastore.** Os testes criavam 2 Volumes por ambiente descartável. Numa rodada, a criação falhou com `estimated count: 53, limit: 50`: a Free Edition limita o metastore inteiro a 50 Volumes, e outros projetos da conta já ocupam mais de 40. A contagem também não caiu depois de apagar os Volumes dos testes: os apagados continuam contando por um tempo. Solução: os testes não criam mais Volumes; cada ambiente descartável usa uma subpasta `_tests/<nome>` dentro dos dois Volumes que o bundle já criou em dev, e apaga a subpasta no fim. Registrado no ADR 0002 e no runbook.
- **Teste que parecia falhar, mas mostrou a regra 12 funcionando.** O teste que comparava a carteira do SCR com a do core falhou por duas diferenças: as linhas duplicadas do arquivo (regra 12) e os pagamentos de fim de mês lançados em fevereiro (regra 12). O teste foi reescrito para provar exatamente essa diferença.
- **Dados antigos no Lakebase de dev.** O schema `credit_core` da branch `dev` tinha dois dias gerados com as regras da etapa 0. Como as regras novas mudam o resultado desde o primeiro dia (por exemplo, a sazonalidade de janeiro), esse schema foi apagado, com a autorização do Marcos, e o CD o recria do zero com a seed no primeiro deploy depois do merge.

## Como provar que funciona

**Pronto quando:** rodar a ingestão duas vezes seguidas não duplica nenhuma linha.

O teste de aceite `tests/acceptance/test_etapa_1.py` roda o job publicado em dev contra uma cópia descartável de tudo (schema Postgres `tmp_accept_*`, schema UC `tmp_accept_*` para as tabelas Bronze e subpastas `_tests/tmp_accept_*` nos Volumes do bundle) e apaga tudo no fim:

1. simula 5 dias com o fechamento de fevereiro e ingere;
2. guarda as contagens de cada tabela Bronze;
3. ingere de novo, sem gerar nada: contagens iguais e nenhuma chave primária repetida;
4. simula mais um dia e ingere: só entram linhas novas ou alteradas, e a Bronze fica com exatamente uma linha por linha do Lakebase;
5. simula até o fechamento de março, simula a queda (volta a marca d'água para o valor anterior, como se o MERGE tivesse rodado e a marca não) e ingere de novo: nenhuma duplicata, e nenhuma linha reescrita;
6. confere que `limite_credito_mercado` chegou à Bronze: nula em fevereiro, preenchida em março;

e, de quebra, que três execuções separadas do gerador dão o mesmo resultado que uma execução longa em memória.

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance/test_etapa_1.py -m acceptance -s -v
```

A saída real está em `docs/evidencias/etapa-1.md`.

## Como explicar numa entrevista

> "No credit-lakehouse, o sistema de origem é um Postgres gerenciado, o Lakebase, e a Free Edition não tem CDC. Então fiz uma extração incremental por marca d'água: guardo o maior `updated_at` já copiado numa tabela de controle, leio só o que é maior ou igual a ele, gravo na Bronze com MERGE pela chave primária, e só depois avanço a marca. Isso deixa a carga idempotente: se o job cair entre o MERGE e a marca, a próxima execução relê o mesmo intervalo, e o MERGE não insere nada de novo. Tenho um teste de aceite que simula exatamente essa queda. Para os arquivos mensais, usei Auto Loader com trigger `availableNow`, porque o serverless não aceita streaming contínuo e os arquivos chegam uma vez por mês; o checkpoint garante que um arquivo é lido uma vez só. Quando o arquivo do SCR ganhou uma coluna nova, o Auto Loader para de propósito depois de gravar o schema novo, e o retry da tarefa retoma com a coluna nova. Considerei fazer cópia completa todo dia, que também é idempotente, mas ela relê tudo e não escala com o histórico."

## Perguntas que podem cair

1. **Por que `>=` e não `>` na marca d'água?** Com `>`, uma linha gravada com exatamente o mesmo `updated_at` da marca, depois da leitura, seria pulada para sempre. Com `>=`, as linhas da fronteira são relidas, e o MERGE as ignora.
2. **O que acontece se o job cair depois do MERGE e antes de avançar a marca?** A próxima execução lê de novo o mesmo intervalo. As chaves já existem, e `s.updated_at > t.updated_at` é falso, então nada é inserido nem atualizado.
3. **E se a origem apagar uma linha?** A extração por `updated_at` não enxerga exclusões físicas. Num sistema que apaga, seria preciso exclusão lógica (`deleted_at`), CDC de verdade ou uma comparação periódica de chaves. O core deste projeto não apaga linhas.
4. **O que o checkpoint do Auto Loader guarda, e o que o `schemaLocation` guarda?** O checkpoint guarda quais arquivos já foram processados e o progresso do stream. O `schemaLocation` guarda o schema inferido e a evolução dele.
5. **Por que `availableNow` e não um stream contínuo?** O serverless só aceita `availableNow` (e o obsoleto `once`), e os arquivos chegam uma vez por mês: não faz sentido pagar compute ligado esperando.
6. **O que é `_rescued_data`?** É a coluna em que o Auto Loader guarda, em JSON, valores que não couberam no schema (tipo errado, coluna inesperada, diferença de maiúsculas), em vez de perder o dado ou falhar.
7. **O que acontece no `addNewColumns` quando chega uma coluna nova?** O stream grava o schema novo e para com `UnknownFieldException`. Ao reiniciar, usa o schema novo. Aqui quem reinicia é o retry da tarefa no job; reiniciar dentro da mesma tarefa não evita que ela seja marcada como falha.
8. **Por que a Bronze não limpa a sujeira?** A Bronze é a cópia fiel da origem, útil para auditoria e para reprocessar. Limpar ali esconderia o problema e impediria reprocessar a regra de limpeza depois.

## Para fixar (opcional)

1. Mude a condição do MERGE para não ter `AND s.updated_at > t.updated_at` e rode a ingestão duas vezes. O número de linhas muda? E o `_ingestao_em`? Por quê?
2. Troque `cloudFiles.schemaEvolutionMode` para `rescue`, apague o checkpoint de um schema de teste e ingira fevereiro e depois março. Onde foi parar `limite_credito_mercado`?
3. Escreva, em PySpark, uma consulta na Bronze que liste os pagamentos lançados num mês diferente do mês em que foram pagos (`date_trunc('month', created_at) <> date_trunc('month', data_pagamento)`). É a lista que a Silver vai precisar reprocessar.
