# Etapa 2 — Silver

## Em uma frase

A etapa 2 transforma a cópia bruta da Bronze em dados confiáveis: um Lakeflow pipeline limpa a sujeira que o gerador injetou, separa o que não presta numa quarentena com o motivo, mantém a última versão de cada linha nas tabelas Silver e guarda o **histórico** do cadastro na `dim_cliente` (SCD tipo 2). Ela existe porque a Gold (etapa 3) só pode calcular carteira, inadimplência e provisão sobre dados validados, e porque a pergunta "qual era a renda do cliente quando ele contratou?" exige histórico, não só o estado atual.

## O desenho

```mermaid
flowchart LR
    subgraph Bronze["schema bronze"]
        BL[(6 tabelas do core<br/>atualizadas por MERGE<br/>CDF ligado)]
        BF[(bureau_mensal<br/>scr_mercado_mensal<br/>só inserções)]
    end

    subgraph Pipeline["Lakeflow pipeline credit-lakehouse-silver (serverless, triggered)"]
        CDF["changes(): readChangeFeed<br/>insert + update_postimage"]
        CV["clientes_validados (privada)<br/>expect_all: documento_valido"]
        PV["pagamentos_validados (privada)<br/>expect_all: contrato_existe<br/>join stream-static com contratos"]
        BP["bureau_mensal_preparado (MV privada)<br/>dedupe + 2 formatos de data"]
        SP["scr_mercado_mensal_preparado (MV privada)<br/>dedupe + coluna nova tipada"]
    end

    subgraph Silver["schema silver"]
        S1[(clientes · propostas · contratos<br/>parcelas · pagamentos · eventos_cobranca<br/>SCD tipo 1)]
        Q[(clientes_quarentena<br/>pagamentos_quarentena<br/>bureau_mensal_quarentena<br/>scr_mercado_mensal_quarentena)]
        M[(bureau_mensal<br/>scr_mercado_mensal<br/>materialized views)]
        EL[(_event_log_silver)]
    end
    G[(gold.dim_cliente<br/>SCD tipo 2)]

    BL --> CDF
    CDF --> CV
    CDF --> PV
    CDF -->|AUTO CDC SCD1| S1
    CV -->|válidos: AUTO CDC SCD1| S1
    CV -->|válidos: AUTO CDC SCD2| G
    CV -->|inválidos| Q
    PV -->|válidos: AUTO CDC SCD1| S1
    PV -->|órfãos| Q
    BF --> BP --> M
    BF --> SP --> M
    BP --> Q
    SP --> Q
    Pipeline -. métricas .-> EL
```

No job diário, o pipeline é a tarefa `silver`, que roda depois das duas tarefas de ingestão:

```mermaid
flowchart LR
    ddl --> simular --> extrair_lakebase --> silver
    simular --> ingerir_arquivos --> silver
```

## Os conceitos

### Lakeflow pipeline

**O que é.** Um Lakeflow pipeline (o antigo Delta Live Tables) é um programa **declarativo**: você diz quais tabelas existem e de onde cada uma vem, e o motor descobre a ordem de execução (o grafo), cria as tabelas, guarda checkpoints, aplica as regras de qualidade e registra tudo num event log. Você não escreve `writeStream`, nem `MERGE`, nem a ordem das etapas.

**Como funciona.** O arquivo Python do pipeline declara datasets com decoradores do módulo `pyspark.pipelines` (importado como `dp`). Cada função decorada devolve um DataFrame, que é a definição do dataset. A cada **update** (execução) o motor:
1. lê todas as definições e monta o grafo de dependências (quem lê quem);
2. valida o grafo (por exemplo, não pode haver ciclo: veja "O que deu errado");
3. atualiza cada dataset na ordem certa: incrementalmente para streaming tables e recalculando (de forma incremental, quando consegue) as materialized views.

**Onde aparece.** `src/pipelines/silver.py` (o pipeline) e `resources/silver.pipeline.yml` (a declaração no bundle). Doc: https://docs.databricks.com/aws/en/ldp/developer/python-ref

```python
from pyspark import pipelines as dp  # o módulo só existe dentro de um pipeline
```

Detalhe importante: `import pyspark.pipelines` **falha fora de um pipeline** (testamos com Databricks Connect: `PIPELINES_NOT_SUPPORTED`). Por isso as regras ficam em `src/credit_lakehouse/silver/transforms.py`, que só usa `pyspark.sql` e pode ser testado em qualquer lugar, e o arquivo do pipeline só "liga os fios".

### Streaming table × materialized view

São os dois tipos de tabela que um pipeline publica. A diferença está em **como cada um se atualiza**.

| | Streaming table (`@dp.table` com DataFrame de stream, ou `create_streaming_table`) | Materialized view (`@dp.materialized_view`) |
|---|---|---|
| Como lê a fonte | Como stream: cada update processa só o que chegou desde o último checkpoint | Como lote: o resultado é sempre igual à consulta sobre a fonte inteira |
| Estado | Checkpoint; cada linha da fonte é processada uma vez | Nenhum estado visível; o motor decide se recalcula tudo ou só a parte que mudou |
| Bom para | Fontes que crescem (logs, mudanças), CDC, baixa latência | Agregações, deduplicação, joins que precisam ver tudo, fontes pequenas |
| Cuidado | Se a lógica mudar, as linhas antigas não são reprocessadas sem full refresh | Pode recalcular muita coisa se a fonte for grande |

**No projeto:**
- **Streaming tables** para as entidades do Lakebase (`clientes`, `contratos`, `pagamentos` etc.), porque chegam como um fluxo de mudanças e o AUTO CDC exige um alvo streaming.
- **Materialized views** para os arquivos mensais (`bureau_mensal`, `scr_mercado_mensal`). Remover duplicatas pela chave natural exige ver o mês inteiro, e o volume é pequeno (um arquivo por mês).

Doc: https://docs.databricks.com/aws/en/ldp/best-practices/

### Change Data Feed (CDF) da Bronze

**O problema.** Um stream do Spark sobre uma tabela Delta assume que a tabela só **cresce**. Se a tabela recebe `UPDATE`, `DELETE` ou `MERGE`, o stream **falha** (https://docs.databricks.com/aws/en/structured-streaming/delta-lake). E a Bronze do Lakebase é justamente escrita por `MERGE` (etapa 1).

**O que é o CDF.** Com `delta.enableChangeDataFeed = true`, cada commit da tabela também registra **as linhas que mudaram**, com três colunas extras:

| Coluna | Significado |
|---|---|
| `_change_type` | `insert`, `update_preimage` (a linha **antes** do update), `update_postimage` (a linha **depois**), `delete` |
| `_commit_version` | versão da tabela em que a mudança aconteceu |
| `_commit_timestamp` | quando o commit aconteceu |

Exemplo: o MERGE muda a renda do cliente 7 de 3.000 para 5.000. O CDF desse commit traz duas linhas:

| cliente_id | renda_mensal | _change_type |
|---|---|---|
| 7 | 3000.00 | update_preimage |
| 7 | 5000.00 | update_postimage |

**No projeto.** A extração liga o CDF em cada tabela Bronze ([`lakebase_extract.py`](../../src/credit_lakehouse/ingestion/lakebase_extract.py), função `enable_change_data_feed`), e o pipeline lê as mudanças com `readChangeFeed` ([`silver.py:61`](../../src/pipelines/silver.py), função `changes`), ficando só com a imagem nova de cada linha (`insert` e `update_postimage`). Doc: https://docs.databricks.com/aws/en/delta/delta-change-data-feed. A decisão está no [ADR 0007](../adr/0007-silver-lendo-o-change-data-feed-da-bronze.md).

### Expectations (avisar, descartar, falhar)

**O que é.** Uma expectation é uma regra de qualidade declarada junto com o dataset: um nome e uma expressão SQL booleana. A cada update o motor conta quantas linhas passaram e quantas falharam, e grava isso no event log. O que acontece com a linha que falha depende do tipo:

| Decorador | Comportamento | Quando usar |
|---|---|---|
| `@dp.expect` / `@dp.expect_all` | **avisa**: a linha segue, a falha só é contada | Medir, ou quando você mesmo vai separar as linhas (nosso caso) |
| `@dp.expect_or_drop` / `@dp.expect_all_or_drop` | **descarta** a linha | A linha ruim não interessa a ninguém |
| `@dp.expect_or_fail` / `@dp.expect_all_or_fail` | **falha** o update inteiro (rollback) | Invariantes que nunca podem ser violados |

As versões `_all` recebem um dicionário `{nome: expressão}`. Doc: https://docs.databricks.com/aws/en/ldp/expectations

### O padrão de quarentena adotado

A doc mostra o padrão "quarantine invalid records" (https://docs.databricks.com/aws/en/ldp/expectation-patterns): um dataset com as regras como **aviso** e uma coluna que diz se a linha está em quarentena; depois, uma leitura com as válidas e outra com as inválidas. Adotamos esse padrão, com tabelas publicadas no lugar das views ([ADR 0006](../adr/0006-quarentena-e-expectations-na-silver.md)):

```mermaid
flowchart LR
    B[Bronze] --> P["X_validados (privada)<br/>expect_all(regras) = aviso<br/>motivo_quarentena"]
    P -->|motivo IS NULL| L[(X)]
    P -->|motivo IS NOT NULL| Q[(X_quarentena)]
```

| Tabela | Regra | Sujeira que pega |
|---|---|---|
| `clientes_quarentena` | `documento_valido` | CPF/CNPJ com dígito verificador errado |
| `pagamentos_quarentena` | `contrato_existe` | Pagamento sem contrato (órfão) |
| `bureau_mensal_quarentena` | `data_referencia_valida` | Data que não converte em nenhum dos dois formatos |
| `scr_mercado_mensal_quarentena` | `sem_dados_resgatados` | Valor que o Auto Loader não encaixou no schema (`_rescued_data`) |

E as sujeiras que **não** são quarentena:
- **CPF com máscara**: é padronizado (só dígitos), e a coluna `documento_com_mascara` registra que veio mascarado.
- **Linha duplicada** nos arquivos mensais: removida pela chave natural (cliente + mês).
- **Pagamento lançado depois do fechamento**: é válido; fica marcado com `chegou_apos_fechamento` e `mes_reprocessar`, para a Gold refazer o mês (etapa 3).
- **Coluna nova** no SCR (`limite_credito_mercado`): chega como texto (CSV) e é convertida para `DECIMAL(14,2)`; antes de 2024-03 ela é nula.

### AUTO CDC e SCD tipo 1 × tipo 2

**SCD** (*slowly changing dimension*) é a forma de guardar um cadastro que muda devagar.
- **Tipo 1**: guarda só a versão atual. A mudança sobrescreve.
- **Tipo 2**: guarda todas as versões, cada uma com o período de validade.

Exemplo com o cliente 7, que mudou a renda em 10/03/2024:

**Antes da mudança** (igual nos dois tipos):

| cliente_id | renda_mensal | segmento | __START_AT | __END_AT |
|---|---|---|---|---|
| 7 | 3000.00 | Varejo | 2024-01-10 08:00 | *(nulo)* |

**Depois, SCD tipo 1** (`silver.clientes`): a linha é sobrescrita.

| cliente_id | renda_mensal | segmento |
|---|---|---|
| 7 | 5000.00 | Varejo |

**Depois, SCD tipo 2** (`gold.dim_cliente`): a versão antiga é fechada, e uma nova abre.

| cliente_id | renda_mensal | segmento | __START_AT | __END_AT |
|---|---|---|---|---|
| 7 | 3000.00 | Varejo | 2024-01-10 08:00 | 2024-03-10 08:00 |
| 7 | 5000.00 | Varejo | 2024-03-10 08:00 | *(nulo)* |

A versão vigente é a que tem `__END_AT` nulo. Para saber a renda do cliente numa data `d`, use `__START_AT <= d AND (__END_AT > d OR __END_AT IS NULL)`.

**AUTO CDC** (`dp.create_auto_cdc_flow`, o antigo `apply_changes`) faz isso sozinho: recebe um fluxo de mudanças, a chave e a coluna que ordena as mudanças, e mantém o alvo em SCD 1 ou 2. Sem ele, seria um `MERGE` escrito à mão com a lógica de fechar e abrir versões, tratar empates e mudanças atrasadas. Doc: https://docs.databricks.com/aws/en/ldp/cdc e https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes

### Dados fora de ordem (`sequence_by`)

Num sistema real, uma mudança pode chegar **depois** de outra mais nova (fila atrasada, reprocessamento). O AUTO CDC não usa a ordem de chegada: usa a coluna de `sequence_by` (no projeto, `updated_at`, a hora da mudança no core). Resultado, testado em `tests/integration/test_silver_pipeline.py`:

| Chegada | Mudança do cliente 1 | `updated_at` |
|---|---|---|
| 1ª | renda 3.000 | T1 (jan) |
| 2ª | renda 5.000 | T3 (mar) |
| 3ª (atrasada) | renda 4.000 | T2 (fev) |

- **SCD 2** (`dim_cliente`): a versão atrasada entra **no meio** da história: 3.000 [T1, T2), 4.000 [T2, T3), 5.000 [T3, ∞).
- **SCD 1** (`clientes`): continua com 5.000, porque T3 > T2. A mudança atrasada não sobrescreve a mais nova.

### Join stream-static

Para saber se um pagamento tem contrato, cada micro-lote do stream de pagamentos é cruzado com a tabela **estática** de contratos (lida inteira, como lote, a cada micro-lote). Usamos `F.broadcast` porque a lista de contratos é pequena: ela é copiada para todos os executores, e o stream não precisa de shuffle. Doc: https://docs.databricks.com/aws/en/transform/join. Ver [`silver.py:191`](../../src/pipelines/silver.py).

### Window functions na deduplicação

`dedupe_latest` ([`transforms.py:96`](../../src/credit_lakehouse/silver/transforms.py)) numera as linhas de cada chave natural (`row_number` numa janela `partitionBy(cliente_id, mes_referencia).orderBy(_ingestao_em, _arquivo_origem)`) e fica só com a número 1. Isso dá um resultado determinístico, diferente de `dropDuplicates`, que pode manter qualquer uma das cópias.

### Event log do pipeline

Cada pipeline grava um log de eventos: definição dos datasets, progresso de cada flow, erros e **métricas de qualidade**. Configuramos o bundle para publicá-lo como tabela (`event_log:` em `resources/silver.pipeline.yml`), então ele fica em `silver._event_log_silver` e pode ser consultado com SQL. Doc: https://docs.databricks.com/aws/en/ldp/monitor-event-logs

```sql
SELECT e.dataset, e.name, sum(e.passed_records) AS passaram, sum(e.failed_records) AS falharam
FROM (
  SELECT explode(from_json(details:flow_progress:data_quality:expectations,
    'array<struct<name: string, dataset: string, passed_records: bigint, failed_records: bigint>>')) AS e
  FROM credit_dev.silver._event_log_silver        -- em dev o schema tem o prefixo do usuário
  WHERE event_type = 'flow_progress'
)
GROUP BY 1, 2
ORDER BY 1, 2;
```

Linha a linha:
- `event_type = 'flow_progress'`: só os eventos de progresso de cada flow, que trazem as métricas;
- `details:flow_progress:data_quality:expectations`: o operador `:` navega dentro do JSON da coluna `details`;
- `from_json(..., 'array<struct<...>>')`: converte o texto JSON num array de structs tipado;
- `explode`: uma linha por expectation;
- `sum(...)`: soma todos os updates. Numa streaming table cada linha é processada uma vez, então a soma bate com o total de linhas que falharam. Numa **materialized view** não: cada refresh recalcula e conta de novo. No teste de aceite, a data quebrada do bureau (1 linha) aparece como 3 falhas, uma por update. Para uma MV, olhe só o último update.

O event log chama o dataset pelo nome completo (`catálogo.schema.tabela`), mesmo quando ele é privado. As expectations de `create_streaming_table` aparecem com o nome do flow (`auto_cdc_clientes` etc.). Expectations `_or_fail` não registram métrica.

### Teste unitário de pipeline

A doc tem um framework de teste de pipeline (Beta, Runtime 18.1+): https://docs.databricks.com/aws/en/ldp/unit-testing. Ele roda pelo editor de pipelines ou pela CLI e não aceita Spark Connect. Optamos por duas camadas com a mesma ideia (entrada fixa → saída esperada):

1. **Funções puras** (`tests/unit/test_silver_transforms.py`): Spark de verdade via **Databricks Connect** com serverless. Cada regra é comparada com a implementação de referência em Python do gerador (por exemplo, `is_valid_cpf`).
2. **O pipeline inteiro** (`tests/integration/test_silver_pipeline.py`): o teste escreve uma Bronze pequena à mão, cria uma **cópia descartável** do pipeline implantado apontando para schemas temporários, roda um update a cada mudança e confere a saída.

## Como o código funciona

### 1. Validação de CPF e CNPJ só com funções nativas

[`transforms.py:26-80`](../../src/credit_lakehouse/silver/transforms.py)

O dígito verificador do CPF é calculado assim: cada um dos 9 primeiros dígitos é multiplicado por um peso (10, 9, ..., 2); some tudo; `resto = soma % 11`; o dígito é 0 se `resto < 2`, senão `11 − resto`. O segundo dígito repete a conta sobre os 10 primeiros, com pesos de 11 a 2. O CNPJ usa a mesma ideia, com pesos `5,4,3,2,9,8,7,6,5,4,3,2` e `6,5,4,3,2,9,8,7,6,5,4,3,2`.

```python
def only_digits(col: Column) -> Column:
    return F.regexp_replace(col, r"[^0-9]", "")
```
- Troca tudo que não é dígito por nada: `"529.982.247-25"` vira `"52998224725"`.

```python
def _digit(digits: Column, position: int) -> Column:
    return F.substring(digits, position, 1).cast("int")
```
- `substring(texto, posição, 1)` pega um caractere (a posição começa em 1), e o `cast("int")` o transforma em número.

```python
def _check_digit(digits: Column, weights: list[int]) -> Column:
    weighted = reduce(
        lambda acc, c: acc + c,
        [_digit(digits, i + 1) * w for i, w in enumerate(weights)],
    )
    rest = weighted % 11
    return F.when(rest < 2, F.lit(0)).otherwise(11 - rest)
```
- A list comprehension monta **expressões** (não valores): `dígito1 * 10`, `dígito2 * 9`, ... Nada é calculado no Python.
- `reduce` soma essas expressões numa só: `d1*10 + d2*9 + ... + d9*2`.
- `% 11` e `when/otherwise` completam a regra. O Spark recebe uma única expressão SQL e a calcula no motor, linha a linha, sem passar pelo Python.

```python
def is_valid_cpf(digits: Column) -> Column:
    return (
        (F.length(digits) == 11)
        & ~_all_same_digit(digits)
        & (_check_digit(digits, CPF_WEIGHTS_1) == _digit(digits, 10))
        & (_check_digit(digits, CPF_WEIGHTS_2) == _digit(digits, 11))
    )
```
- Tamanho 11; não pode ter todos os dígitos iguais (`11111111111` passa na conta, mas é inválido por convenção, o que `_all_same_digit` testa com a regex `^(\d)\1*$`, em que `\1` repete o primeiro dígito); e os dois dígitos verificadores precisam bater.

```python
def is_valid_document(tipo_pessoa: Column, digits: Column) -> Column:
    valid = F.when(tipo_pessoa == "PF", is_valid_cpf(digits)).when(
        tipo_pessoa == "PJ", is_valid_cnpj(digits)
    )
    return F.coalesce(valid, F.lit(False))
```
- CPF para PF, CNPJ para PJ. Um tipo desconhecido ou um documento nulo dá nulo no `when`, e o `coalesce` transforma esse nulo em `False`: um documento é válido só quando a validação diz que sim.

**Por que não uma UDF Python?** Uma UDF obriga o Spark a mandar cada linha do motor (JVM/Photon) para um processo Python e de volta, o que custa serialização. Também impede otimizações, porque o motor não enxerga o que a função faz. Com funções nativas, a regra inteira vira uma expressão que o motor otimiza. O teste `test_document_validation_matches_the_reference_implementation` confere 247 documentos (válidos, mascarados, com dígito errado, curtos, longos, CPF no lugar de CNPJ, nulo) contra a implementação em Python do gerador.

### 2. Do CDF da Bronze ao SCD tipo 2

[`silver.py:61-73`](../../src/pipelines/silver.py) e [`silver.py:118-180`](../../src/pipelines/silver.py)

```python
def changes(table: str):
    return (
        spark.readStream.option("readChangeFeed", "true")
        .table(bronze(table))
        .where(F.col("_change_type").isin("insert", "update_postimage"))
        .drop(*CDF_COLUMNS)
    )
```
- `readStream.option("readChangeFeed", "true")`: em vez das linhas da tabela, o stream entrega as **mudanças** de cada commit. Sem `startingVersion`, a primeira execução recebe a tabela inteira como `insert` e, depois, só os commits novos.
- `where(... isin("insert", "update_postimage"))`: fica com a imagem **nova** de cada linha. A `update_preimage` (o valor antigo) não interessa, porque o AUTO CDC já sabe o que tinha.
- `drop(...)`: tira as colunas do CDF, que não fazem parte do dado.

```python
@dp.table(name="clientes_validados", private=True, comment="...")
@dp.expect_all(CLIENTES_RULES)  # {"documento_valido": "documento_valido"}
def clientes_validados():
    df = changes("clientes").withColumn("cpf_cnpj_origem", F.col("cpf_cnpj"))
    df = df.withColumn("cpf_cnpj", T.only_digits(F.col("cpf_cnpj_origem")))
    df = df.withColumn("documento_com_mascara", F.col("cpf_cnpj") != F.col("cpf_cnpj_origem"))
    df = df.withColumn(
        "documento_valido", T.is_valid_document(F.col("tipo_pessoa"), F.col("cpf_cnpj"))
    )
    return with_reason(df, CLIENTES_RULES)
```
- `private=True`: a tabela existe só dentro do pipeline e não aparece no catálogo.
- `@dp.expect_all(...)`: a regra como **aviso**. A linha segue, e a contagem vai para o event log.
- Guarda o documento original, tira a máscara, marca se havia máscara, valida e, por fim, `with_reason` preenche `motivo_quarentena` com o nome das regras quebradas.

```python
dp.create_streaming_table(name=gold("dim_cliente"), comment=..., schema=S.DIM_CLIENTE.ddl())
dp.create_auto_cdc_flow(
    target=gold("dim_cliente"),
    source="clientes_validos",
    keys=["cliente_id"],
    sequence_by=F.col("updated_at"),
    column_list=[...],  # as colunas do cadastro, sem __START_AT/__END_AT
    stored_as_scd_type=2,
    track_history_column_list=["renda_mensal", "segmento", "agencia"],
    name="auto_cdc_dim_cliente",
)
```
- `create_streaming_table`: declara o alvo. O `schema` traz tipo e comentário de cada coluna, inclusive `__START_AT` e `__END_AT`, que a doc exige com o mesmo tipo do `sequence_by` (`TIMESTAMP`).
- `source="clientes_validos"`: uma view temporária com as mudanças que passaram nas regras.
- `keys`: identifica "o mesmo cliente" entre as versões.
- `sequence_by`: ordena as mudanças pela hora em que aconteceram no core, e não pela hora em que chegaram.
- `stored_as_scd_type=2`: mantém o histórico.
- `track_history_column_list`: só essas três colunas abrem versão nova. Se mudar o nome, a versão vigente é atualizada no lugar (testado em `test_untracked_change_updates_in_place`).

A mesma view alimenta `scd1_table(S.CLIENTES, ["cliente_id"], "clientes_validos")`, que cria `silver.clientes` com `stored_as_scd_type=1`.

### 3. Schemas declarados com comentário

[`schemas.py`](../../src/credit_lakehouse/silver/schemas.py)

Cada tabela publicada tem um `TableSpec` (nome, comentário e colunas com tipo e comentário). Ele é usado duas vezes:
- `spec.ddl()` gera o texto `` `cliente_id` INT COMMENT '...', ... ``, passado como `schema=` ao decorador. É assim que toda coluna da Silver aparece comentada no Unity Catalog.
- `T.conform(df, cols(spec))` faz o `select` final, com `cast` para o tipo declarado. Assim o DataFrame sempre bate com o schema declarado (por exemplo, o `char(2)` do Postgres vira `STRING`).

Como as duas coisas saem da mesma lista, não há como o comentário de uma coluna ficar para trás quando o tipo muda. O teste `test_every_table_and_column_has_a_comment` garante que nenhuma coluna fica sem descrição.

## As decisões

| Decisão | Alternativas | Escolha e porquê | ADR |
|---|---|---|---|
| Como ler a Bronze que recebe MERGE | `skipChangeCommits`; materialized view; ler o Postgres direto | **CDF + AUTO CDC**: `skipChangeCommits` perderia justamente os updates; uma MV não guarda histórico | [0007](../adr/0007-silver-lendo-o-change-data-feed-da-bronze.md) |
| Quarentena | `expect_or_drop`; duas tabelas com a regra invertida | **Padrão da doc** (aviso + motivo) com tabelas publicadas: nada some, a métrica não sai em dobro e a regra é escrita uma vez | [0006](../adr/0006-quarentena-e-expectations-na-silver.md) |
| Validar CPF | UDF Python; biblioteca externa | **Funções nativas**: roda no motor, sem serialização, e é testável contra a referência | — |
| Onde fica a `dim_cliente` | No schema silver | **No schema gold**, publicada pelo mesmo pipeline com nome qualificado: é dimensão da estrela da etapa 3 | [0007](../adr/0007-silver-lendo-o-change-data-feed-da-bronze.md) |
| Arquivos mensais | Streaming table com `dropDuplicates` (estado infinito) | **Materialized view** com `row_number`: determinística, vê o mês inteiro, volume pequeno | [0007](../adr/0007-silver-lendo-o-change-data-feed-da-bronze.md) |
| Como testar o pipeline | Framework Beta de teste de pipeline | **Cópia descartável do pipeline implantado** + funções puras com Databricks Connect: roda pela CLI e no CI, com o mesmo código que vai para dev | — |

## O que deu errado e como foi resolvido

1. **`spark.catalog.tableExists` não funciona dentro de um pipeline.** Antes do primeiro fechamento de mês não existe a Bronze dos arquivos, e o pipeline precisa seguir. O primeiro jeito (perguntar ao catálogo) falhou com `Py4JSecurityException: Method ... tableExists ... is not whitelisted`. Solução: tentar ler e capturar `AnalysisException` ([`silver.py:246`](../../src/pipelines/silver.py)). Também vimos que, dentro do pipeline, `spark.read.table` já falha na hora da leitura, e não só quando a consulta roda.
2. **`try_to_date(col, F.lit(fmt))` falhou com `NOT_ITERABLE`** no runtime do pipeline, embora funcionasse no Databricks Connect (Spark 4.2). As versões de PySpark são diferentes. Solução: passar o formato como texto (`try_to_date(col, "dd/MM/yyyy")`), que funciona nas duas.
3. **Ciclo no grafo nos testes.** Na primeira versão do teste, Bronze e Silver estavam no mesmo schema descartável: `silver.propostas` lia `bronze.propostas`, que era ela mesma. O erro foi `Graph is not topologically sorted. There is a cycle between ...propostas and propostas_mudancas`. Solução: dois schemas descartáveis (um para a Bronze e um para Silver e Gold).
4. **Chave duplicada no bundle.** O schema `silver` e o pipeline não podem ter a mesma chave em `resources` (`multiple resources ... have been defined with the same key: silver`). O pipeline virou `pipeline_silver`.
5. **Cenário curto demais no teste de aceite.** A primeira versão simulava 5 dias: todos os números bateram, mas não havia nenhum pagamento ainda (a primeira parcela vence um mês depois do contrato), então a quarentena de pagamentos não era exercitada. O teste agora exige que cada tipo de sujeira apareça pelo menos uma vez e usa 45 dias, escolhidos por uma simulação em memória.
6. **Por que o `try_to_date` e não o `to_date`.** Com o modo ANSI ligado (padrão no serverless), `to_date('2024-02-32', ...)` derrubaria a consulta inteira. O `try_to_date` devolve nulo, e a linha vai para a quarentena.

## Como provar que funciona

**Pronto quando:** uma mudança de renda no Lakebase vira uma nova versão na `dim_cliente`.

O teste `tests/acceptance/test_etapa_2.py` roda em dev, em cópias descartáveis de tudo:
1. simula 45 dias a partir de 20/01/2024 (dois fechamentos de mês, primeiras parcelas pagas, pagamentos órfãos e atrasados, uma data quebrada), ingere e roda a cópia do pipeline; guarda a versão vigente do menor `cliente_id`;
2. muda a renda dele **direto no Lakebase** (`UPDATE ... SET renda_mensal = renda_mensal + 1000, updated_at = localtimestamp`);
3. roda a ingestão e o pipeline;
4. confere que a versão antiga foi fechada (`__END_AT` preenchido, igual ao `__START_AT` da nova) e que a nova é a vigente com a renda nova;
5. roda de novo sem mudanças e confere que nenhuma versão apareceu;
6. confere que cada quarentena tem **exatamente** as linhas sujas que o gerador injetou para a seed 42 (calculadas por uma simulação em memória dos mesmos dias) e que o event log conta os mesmos pagamentos órfãos.

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance/test_etapa_2.py -m acceptance -s
```

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/integration -m integration -s
```

A saída e os números estão em [`docs/evidencias/etapa-2.md`](../evidencias/etapa-2.md).

## Como explicar numa entrevista

"A Bronze do meu projeto é escrita por MERGE, porque a extração do Postgres é incremental. Isso cria um problema para a Silver: um stream sobre uma tabela Delta que recebe updates quebra. Liguei o Change Data Feed na Bronze, e o Lakeflow pipeline lê só as imagens novas das linhas. Essas mudanças vão para o AUTO CDC, que mantém as tabelas Silver em SCD tipo 1 e a dimensão de clientes em SCD tipo 2. O histórico só abre versão quando muda renda, segmento ou agência, e as mudanças fora de ordem se resolvem pelo `updated_at`, não pela ordem de chegada. A qualidade segue o padrão de quarentena da Databricks: as regras são expectations de aviso num dataset privado, que geram métricas no event log, e as linhas que falham vão para uma tabela de quarentena com o motivo. Nada some sem rastro. A validação do CPF é feita só com funções nativas do Spark, sem UDF. Descartei o `skipChangeCommits`, que a doc recomenda para a maioria dos casos, porque ele ignora justamente os commits de update, que é onde a mudança de renda chega. Provo tudo com um teste de aceite: mudo a renda no Postgres, rodo o job e confiro que a versão antiga fechou, que a nova abriu e que uma segunda execução não cria nada."

## Perguntas que podem cair

1. **Qual a diferença entre streaming table e materialized view?** A streaming table processa só o que chegou desde o último checkpoint (cada linha uma vez); a materialized view garante que o resultado é igual à consulta sobre a fonte inteira e é recalculada (incrementalmente, quando dá). Streaming para fluxos e CDC; MV para agregações e deduplicação.
2. **Por que não `expect_or_drop`?** Porque a linha descartada some. Com aviso + quarentena, ela fica guardada com o motivo e a métrica continua no event log.
3. **SCD 1 ou SCD 2: quando usar cada um?** SCD 1 quando só o estado atual importa (corrigir um nome). SCD 2 quando a análise precisa do valor na época (a renda do cliente quando ele contratou, para estudar a inadimplência por faixa de renda).
4. **O que acontece se uma mudança chegar atrasada?** O AUTO CDC ordena pelo `sequence_by`. No SCD 2, a versão entra no ponto certo da história; no SCD 1, ela não sobrescreve uma mudança mais nova.
5. **Por que o stream sobre a Bronze precisa do CDF?** Porque a Bronze recebe MERGE, e um stream Delta comum falha quando a fonte tem updates. O CDF transforma cada commit em linhas de mudança, que o stream consegue ler.
6. **Por que não usar UDF para validar o CPF?** A UDF Python serializa cada linha entre a JVM e o Python e esconde a lógica do otimizador. Funções nativas viram uma expressão que o motor executa direto.
7. **Como você mede a qualidade?** Pelo event log do pipeline: `flow_progress.data_quality.expectations` traz `passed_records` e `failed_records` por regra. O teste confere que a contagem de órfãos no event log bate com a tabela de quarentena.
8. **O que é `track_history_column_list`?** A lista de colunas cuja mudança abre versão nova no SCD 2. Uma mudança só nas outras colunas atualiza a versão vigente no lugar.

## Para fixar (opcional)

1. Na `dim_cliente` de dev, escreva a consulta que devolve a renda de cada cliente em 2024-02-15 (dica: `__START_AT <= d AND (__END_AT > d OR __END_AT IS NULL)`).
2. Acrescente uma regra `renda_positiva` (`renda_mensal > 0`) ao dicionário `CLIENTES_RULES` e veja, no event log, a nova métrica aparecer com zero falhas.
3. Mude o `track_history_column_list` para incluir `nome` e rode o teste de integração: qual teste quebra, e por quê?
