# Etapa 4 — Otimização e governança

## Em uma frase

A etapa mede a Gold com dados em escala, acha o gargalo da consulta mais lenta e o corrige (25% mais rápida, 98% menos bytes lidos), e protege CPF e renda com máscaras, filtro por agência, tags e políticas ABAC no Unity Catalog, tudo declarado como código.

## O desenho

```mermaid
flowchart LR
  subgraph job["Lakeflow Job diário"]
    ddl --> simular --> ext[extrair_lakebase] & arq[ingerir_arquivos]
    ext & arq --> gov[governanca]
    gov --> pipe[pipeline]
    pipe --> gi[gold_incremental] --> tq[testes_qualidade]
    pipe --> tag[etiquetar_pii]
  end
  gov -. cria .-> F["funções: mascara_cpf_cnpj, mascara_renda, filtro_agencia<br/>tabela acesso_agencia"]
  gov -. cria .-> P["políticas ABAC em Bronze e Silver<br/>(tag pii)"]
  pipe -. declara MASK e ROW FILTER .-> D[gold.dim_cliente]
  gi -. grava segmento + CLUSTER BY .-> FCT[gold.fct_carteira_mensal]
```

Quem vê o quê:

```mermaid
flowchart TD
  A[analistas] -->|USE CATALOG| C[(catálogo credit_dev)]
  E[engenharia] -->|ALL PRIVILEGES| C
  C --> G[schema gold]
  A -->|USE SCHEMA + SELECT| G
  G --> DC[dim_cliente]
  DC -->|CPF: só 2 últimos dígitos<br/>renda: NULL<br/>agências 0001 e 0002| A
  DC -->|tudo aberto, todas as agências| E
  SP[service principal do job] -->|CPF mascarado, todas as agências| DC
```

## Os conceitos

### Liquid clustering (no lugar de partição e ZORDER)

**O que é.** Uma forma de organizar os arquivos de uma tabela Delta pelos valores de até 4 colunas (as chaves de clustering). Linhas com valores próximos ficam nos mesmos arquivos. Cada arquivo guarda o mínimo e o máximo de cada coluna, então uma consulta com `WHERE mes_referencia = '2025-12'` pula os arquivos cujo intervalo não contém esse mês. Isso é o **data skipping**, ou poda de arquivos.

**Por que não partição.** Partição (`PARTITIONED BY mes`) cria uma pasta por valor. Com valores demais, ela gera arquivos pequenos; para mudar a coluna, é preciso reescrever a tabela. O `ZORDER` organiza os arquivos, mas precisa ser refeito inteiro a cada `OPTIMIZE`. O liquid clustering é incremental: o `OPTIMIZE` só reorganiza o que mudou, e as chaves podem mudar com um `ALTER TABLE`. Doc: https://docs.databricks.com/aws/en/tables/clustering

**Onde aparece.** `src/credit_lakehouse/gold/schemas.py` (`CLUSTER_BY`) e `create_table_sql` / `ensure_table` em `src/credit_lakehouse/gold/incremental.py`:

```sql
CREATE TABLE IF NOT EXISTS ... (...) CLUSTER BY (`mes_referencia`, `sk_produto`)
  COMMENT '...' TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days', ...)
-- tabela que já existia:
ALTER TABLE ... CLUSTER BY (`mes_referencia`, `sk_produto`);
OPTIMIZE ... FULL;   -- reorganiza também os dados antigos, uma vez
```

**Lição medida.** Clustering não é mágica. Quando cada mês já está num arquivo próprio (a escrita mês a mês faz isso naturalmente), o `OPTIMIZE` junta tudo em arquivos maiores e as consultas por mês **pioram** (q1: 633 → 741 ms na escala 400). Ele ajudou de verdade quando a tabela tinha meses misturados (como sai do `MERGE` que fecha vários meses de uma vez) e nos filtros por produto (q5: de 5 arquivos lidos para 1).

### OPTIMIZE, VACUUM e predictive optimization

- **OPTIMIZE** compacta arquivos pequenos e, numa tabela com clustering, os reorganiza pelas chaves. `OPTIMIZE ... FULL` reorganiza tudo, inclusive o que já estava organizado; é usado quando as chaves mudam. Doc: https://docs.databricks.com/aws/en/delta/optimize
- **VACUUM** apaga os arquivos que nenhuma versão recente da tabela usa mais (os que um `MERGE` substituiu). O que fica é decidido pela propriedade `delta.deletedFileRetentionDuration`, que define a janela de **time travel**: depois do VACUUM, não dá para voltar a uma versão mais antiga do que ela. O projeto fixa 7 dias, e o log da tabela fica 30 dias (`delta.logRetentionDuration`). Doc: https://docs.databricks.com/aws/en/delta/vacuum
- **Predictive optimization** é o Databricks rodando `OPTIMIZE`, `VACUUM` e `ANALYZE` sozinho nas tabelas gerenciadas do UC, quando vale a pena. Está ligada no metastore deste workspace (`DESCRIBE CATALOG EXTENDED credit_dev` mostra `ENABLE (inherited from METASTORE ...)`). Por isso o projeto não tem uma tarefa agendada de manutenção: a doc recomenda não duplicar. Doc: https://docs.databricks.com/aws/en/optimizations/predictive-optimization

### Deletion vectors

Num `MERGE` ou `DELETE`, em vez de reescrever o arquivo inteiro para tirar uma linha, o Delta grava um pequeno arquivo à parte dizendo "a linha 1.234 do arquivo X não vale mais". Isso deixa as atualizações muito mais baratas; o `OPTIMIZE` consolida depois. Nas tabelas da Silver eles já vêm ligados (`SHOW TBLPROPERTIES` mostra `delta.enableDeletionVectors = true`), então não houve nada a mudar. Doc: https://docs.databricks.com/aws/en/delta/deletion-vectors

### Como ler um query profile (com a consulta lenta real)

O query profile é o raio X de uma consulta no SQL warehouse (na interface: Query History → a consulta → *See query profile*). Doc: https://docs.databricks.com/aws/en/sql/user/queries/query-profile. O que olhar:

1. **Tempo total × tempo de tarefa.** O tempo total inclui compilar, agendar e entregar o resultado. O tempo de tarefa é o trabalho dos executores somado. Na q2 de antes: 889 ms no total e 1.681 ms de tarefa (há paralelismo). Uma consulta que leva 650 ms com 380 ms de tarefa está no **custo fixo** do warehouse (cerca de 500 ms aqui), e nenhum layout a melhora.
2. **Arquivos lidos × podados** (`read_files_count`, `pruned_files_count`). Antes, a q1 lia 5 arquivos e podava 1; depois do clustering, lê 7 e poda 4 (os arquivos ficaram menores e mais "puros" em mês).
3. **Bytes e linhas lidos.** A q2 lia 632 MB e 13,5 milhões de linhas. Depois, 9,9 MB e 7,5 milhões.
4. **O plano (o grafo).** Na q2 apareceu um `PhotonShuffledHashJoin`: as duas tabelas foram redistribuídas pela chave do join. Esse foi o diagnóstico.

O projeto não copia números da tela: `tools/perf/benchmark.py` lê as mesmas métricas pela Query History API (`GET /api/2.0/sql/history/queries`, com `include_metrics`), procuradas pelo `statement_id` de cada execução. Doc: https://docs.databricks.com/api/workspace/queryhistory

### Shuffle, spill, skew e AQE, com o caso do projeto

- **Shuffle**: redistribuir linhas entre tarefas pela chave, para que linhas com a mesma chave caiam juntas (join e `groupBy` precisam disso). É caro: serializa, grava e lê. Na q2, os 4 milhões de linhas do fato do mês e as 6 milhões de versões da `dim_cliente` passavam por shuffle só para trazer a coluna `segmento`.
- **Broadcast**: em vez de redistribuir as duas tabelas, copiar a menor inteira para cada tarefa. Na `dim_produto` (5 linhas), o otimizador fez isso sozinho. Forçar broadcast na `dim_cliente` (hint `/*+ BROADCAST(c) */`) **piorou**: 866 → 1.118 ms, porque montar a cópia de 6 milhões de linhas custa mais do que o shuffle evitado. Doc: https://docs.databricks.com/aws/en/transform/join
- **Spill**: quando a memória da tarefa acaba e ela grava dados intermediários em disco. Aqui foi 0 em todas as consultas (`spill_to_disk_bytes`), então não era o problema.
- **Skew**: uma chave com muito mais linhas que as outras, o que deixa uma tarefa muito mais lenta que as demais. O caso esperado eram poucos clientes PJ com muitos contratos. Medido: o cliente com mais contratos tem 10, e a média é de cerca de 2, sem skew relevante.
- **AQE (Adaptive Query Execution)**: o Spark reotimiza o plano durante a execução, com os tamanhos reais. Ele junta partições pequenas, troca para broadcast quando um lado ficou pequeno e divide partições com skew. Está sempre ligado no serverless. Doc: https://docs.databricks.com/aws/en/optimizations/aqe

### A correção da q2: atributo no snapshot periódico

A `fct_carteira_mensal` é um **snapshot periódico** (uma foto por contrato e mês). O `gold_incremental` já precisava descobrir qual versão do cliente valia no fim do mês, para gravar a `sk_cliente`. Agora grava também o `segmento` daquela versão (`src/credit_lakehouse/gold/transforms.py`, `portfolio_fact`). O join caro passa a ser feito **uma vez, na escrita**, e não em toda consulta. A `sk_cliente` continua no fato, e a dimensão continua a fonte dos demais atributos.

### Hierarquia de permissões do Unity Catalog

```mermaid
flowchart TD
  M[metastore] --> C[catálogo] --> S[schema] --> T[tabela / view / função / volume]
```

Para ler uma tabela, é preciso `USE CATALOG` no catálogo, `USE SCHEMA` no schema e `SELECT` na tabela. Um privilégio dado num nível vale para tudo abaixo dele (herança): `SELECT` no schema Gold vale para toda tabela da Gold, inclusive as que ainda vão ser criadas. `ALL PRIVILEGES` **não** inclui `MANAGE` (necessário para criar políticas ABAC). Doc: https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference

No projeto:
- `tools/bootstrap.py`: `GRANT ALL PRIVILEGES ON CATALOG credit_dev TO engenharia`; `GRANT USE CATALOG ... TO analistas`;
- `resources/catalog.yml`: o schema `gold` declara `grants` (`analistas`: `USE_SCHEMA`, `SELECT`). O deploy aplica, e nenhum outro schema dá acesso a analistas.

Grupos **de conta** contra grupos **locais do workspace**: só os de conta existem para o UC. `databricks groups create` cria um grupo local, e o `GRANT` falha com `PRINCIPAL_DOES_NOT_EXIST`. O bootstrap cria os grupos pelo SCIM de conta.

### Máscara de coluna

Uma função SQL que recebe o valor da coluna e devolve o que a pessoa pode ver. O UC a aplica em **toda** consulta à tabela, de qualquer ferramenta, inclusive para o dono. A função real (`src/credit_lakehouse/governance/policies.py`, `mask_cpf_function`):

```sql
CREATE OR REPLACE FUNCTION credit_dev.<gov>.mascara_cpf_cnpj(valor STRING)
RETURNS STRING
RETURN CASE WHEN is_account_group_member('engenharia') THEN valor
            WHEN valor IS NULL THEN NULL
            ELSE concat(repeat('*', greatest(length(valor) - 2, 0)), right(valor, 2)) END
```

- linha 1: a função recebe o valor original da coluna; o tipo de retorno tem de ser o tipo da coluna;
- `is_account_group_member('engenharia')`: verdadeiro se **quem está consultando** está no grupo de conta. Ele roda com a identidade de quem consulta, e não de quem criou a função;
- `repeat('*', length - 2)` mais `right(valor, 2)`: `12345678909` vira `*********09`.

A de renda devolve `NULL` para quem não é de engenharia. Uma faixa (arredondar para o milhar) também vazaria informação.

Numa tabela de pipeline, a máscara vai na definição (`src/pipelines/gold.py`):

```python
@dp.materialized_view(
    name=gold(G.DIM_CLIENTE.name),
    schema=G.DIM_CLIENTE.ddl(masks=CUSTOMER_MASKS),   # "... `cpf_cnpj` STRING COMMENT '...' MASK cat.gov.mascara_cpf_cnpj ..."
    row_filter=BRANCH_FILTER,                          # "ROW FILTER cat.gov.filtro_agencia ON (agencia)"
)
```

Doc: https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/ · https://docs.databricks.com/aws/en/ldp/unity-catalog

### Filtro de linha

Uma função que devolve verdadeiro ou falso por linha; a linha só aparece se der verdadeiro. A real (`row_filter_function`):

```sql
CREATE OR REPLACE FUNCTION credit_dev.<gov>.filtro_agencia(agencia_linha STRING) RETURNS BOOLEAN
RETURN CASE
  WHEN EXISTS (SELECT 1 FROM acesso_agencia u WHERE u.principal = current_user())
  THEN EXISTS (SELECT 1 FROM acesso_agencia u WHERE u.principal = current_user()
               AND u.agencia IN ('*', agencia_linha))
  ELSE EXISTS (SELECT 1 FROM acesso_agencia g WHERE is_account_group_member(g.principal)
               AND g.agencia IN ('*', agencia_linha))
END
```

- `agencia_linha`: a agência da linha que está sendo avaliada (a tabela passa a coluna `agencia` com `ON (agencia)`);
- o primeiro `WHEN`: se há linhas de mapeamento **do próprio usuário**, só elas valem (exceção individual tem precedência);
- o `ELSE`: senão, valem as linhas de qualquer grupo de que ele é membro;
- `'*'` significa "todas as agências".

**A armadilha** (aconteceu no teste): se o parâmetro se chamasse `agencia`, dentro da subconsulta `agencia` apontaria para a coluna da tabela de mapeamento, a condição seria sempre verdadeira e o filtro deixaria tudo passar sem dar erro.

A identidade do job recebe `*`: o pipeline (`fct_pagamentos`) e o `gold_incremental` leem a `dim_cliente` e precisam de todas as linhas.

### Tags e ABAC (controle de acesso por atributo)

- **Tag**: um rótulo chave/valor num objeto ou coluna. A **governed tag** `pii` tem valores permitidos (`cpf`, `renda`) e uma permissão para quem pode aplicá-la (ASSIGN). Doc: https://docs.databricks.com/aws/en/database-objects/tags
- **ABAC**: em vez de ligar a máscara coluna por coluna, uma **política** diz "mascare toda coluna com a tag X, neste schema, para estas pessoas". Tabelas novas com a tag ficam cobertas sozinhas. A política real (`abac_policy`):

```sql
CREATE OR REPLACE POLICY `mascara_pii_cpf` ON SCHEMA credit_dev.<bronze>
COLUMN MASK credit_dev.<gov>.mascara_cpf_cnpj
TO `account users` EXCEPT `engenharia`, `<identidade do job>`
FOR TABLES MATCH COLUMNS has_tag_value('pii', 'cpf') AS c ON COLUMN c
```

- `TO ... EXCEPT`: vale para todo mundo, menos engenharia e a identidade do job. A identidade do job precisa estar no `EXCEPT`: senão o pipeline leria a Bronze mascarada e gravaria a Silver com CPFs mascarados **para sempre** (aviso da doc);
- `MATCH COLUMNS has_tag_value(...) AS c ON COLUMN c`: escolhe as colunas pela tag e aplica a máscara nelas.

Por que a Gold não tem política ABAC: a `dim_cliente` já tem máscara direta, e duas máscaras diferentes na mesma coluna para o mesmo usuário fazem a consulta falhar. Doc: https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies

## Como o código funciona

### 1. `src/credit_lakehouse/governance/` (as regras como código)

`policies.py` só monta strings SQL (puro, testado em `tests/unit/test_governance.py`). `main.py` tem `apply(sql, layout, step)`, que recebe **qualquer** função que execute um SQL. No job, ela é `spark.sql`; no sandbox de testes, é o SQL warehouse. O passo `setup` roda antes do pipeline, nesta ordem: tabela de mapeamento, `MERGE` das linhas do código, as 3 funções, as tags e as políticas. O passo `tags` roda depois do pipeline, para marcar as tabelas que a primeira execução acabou de criar.

### 2. `ensure_table` no `gold_incremental`

```python
spark.sql(create_table_sql(name, spec))                 # cria já com CLUSTER BY e retenção
detail = spark.sql(f"DESCRIBE DETAIL {name}").first()   # chaves atuais
properties = {...SHOW TBLPROPERTIES...}
columns = spark.table(name).columns
for kind, value in layout_changes(spec, detail["clusteringColumns"], properties, columns):
```

`layout_changes` (puro, testado em `tests/unit/test_gold_layout.py`) compara a tabela com o código e devolve o que falta: colunas (`ADD COLUMNS ... AFTER`), chaves (`ALTER TABLE CLUSTER BY` mais `OPTIMIZE FULL`) e propriedades. Se entrou coluna, `run` força `recompute_all`: a coluna `segmento` é preenchida para todos os meses na primeira execução depois do deploy.

### 3. `tools/perf/benchmark.py`

- `build`: copia a Gold do sandbox com fator de escala. Cada cliente vira N com chaves deslocadas, e a `sk_cliente` das cópias é `xxhash64(sk_cliente, copia)`, porque a original é um hash que pode ser negativo. Um `INSERT` por arquivo de origem reproduz o layout real.
- `measure`: 5 execuções por consulta, mediana, métricas pela Query History API. O cache de resultados é evitado com `saldo_devedor > -<n>`, um predicado sempre verdadeiro sobre os dados: comentário e `AND 123 > 0` não funcionaram, porque o cache ignora comentários e é consultado depois de o otimizador eliminar constantes.
- `layout`: aplica uma mudança por vez.

## As decisões

| Decisão | Alternativas | Por quê | ADR |
|---|---|---|---|
| `segmento` gravado no fato | broadcast, clustering da dimensão, estatísticas | foi a única que atacou o gargalo medido (o join com a SCD 2) | [0009](../adr/0009-desempenho-da-gold.md) |
| Clustering `(mes_referencia, sk_produto)` | partição por mês, ZORDER, `CLUSTER BY AUTO` | todo consumo filtra o mês; é incremental e muda sem reescrever. `AUTO` ficaria opaco para a medição | 0009 |
| Fator de escala sobre a Gold real | gerar mais clientes no Lakebase | a branch tem 512 MB; a escala preserva as distribuições | 0009 |
| Máscara direta na `dim_cliente`, ABAC na Bronze e na Silver | ABAC em tudo; views dinâmicas | evita duas máscaras na mesma coluna; a view deixaria a tabela base aberta | [0010](../adr/0010-governanca-no-unity-catalog.md) |
| Mapeamento de agências numa tabela | `CASE` fixo na função | muda sem novo deploy da função; a precedência do usuário permite exceções | 0010 |
| Grupos pelo SCIM de conta | grupos do workspace | grupos do workspace não existem para o UC | 0010, [0002](../adr/0002-recursos-da-free-edition.md) |

## O que deu errado e como foi resolvido

1. **Grupos invisíveis para o UC.** Os primeiros grupos, criados pela API do workspace, falharam no `GRANT`. A correção foi criar pelo SCIM de conta (`/api/2.0/account/scim/v2/Groups`). O membro novo levou alguns minutos para aparecer no `is_account_group_member()`. O ADR 0002 foi corrigido.
2. **Filtro que deixava tudo passar.** Parâmetro com o mesmo nome da coluna do mapeamento. A correção foi renomear para `agencia_linha`, e um teste unitário impede a volta do erro.
3. **Cache de resultados escondendo a medição.** A medição voltava do cache mesmo com comentário único e com constante. A correção foi um predicado sobre os dados (runbook).
4. **"Antes" otimista.** A primeira cópia gravava um arquivo por mês, mas a tabela real tem arquivos com 11 a 13 meses. A correção foi copiar arquivo por arquivo.
5. **Volume pequeno demais.** Com 95 mil linhas e com 4,8 milhões, tudo ficava no custo fixo do warehouse. O fator subiu aos poucos (50 → 400 → 1.000).
6. **ASSIGN na tag só pela interface.** É um passo manual do Marcos, registrado no runbook e no status.
7. **`delete_folder` dos testes** falhava quando a pasta sumia sozinha depois do último arquivo. A remoção ficou tolerante.
8. **Cota de 500 tabelas do metastore.** As duas primeiras tentativas do CD da etapa 4 falharam na tarefa `governanca` com `UC_RESOURCE_QUOTA_EXCEEDED`: a contagem estimada era 517, somando todos os catálogos da conta e as tabelas internas dos pipelines. Com a autorização do Marcos, o sandbox local foi apagado, mas a contagem parecia não cair. O motivo é que `list_quotas()` devolve um valor em cache, que ficou um dia inteiro sem atualizar. Já `get_quota(...)` força o recálculo e mostrou 446 na hora. Com isso, a terceira tentativa do CD passou. A lição: medir a cota sempre com `get_quota` (runbook; doc: https://docs.databricks.com/api/uc-resource-quotas/v1/get-quota).

## Como provar que funciona

`tests/acceptance/test_etapa_4.py`:

1. lê `docs/evidencias/etapa-4-desempenho.json` e confere que a consulta mais lenta do "antes" ficou mais rápida no "depois", lendo menos arquivos e menos bytes, e que nenhuma outra piorou mais de 25%;
2. como **service principal** (no CD, fora de `engenharia`): o CPF vem `*********NN` e a renda vem `NULL`;
3. como **membro de `engenharia`** (local): o CPF vem com os 11 ou 14 dígitos;
4. mapeia a identidade atual para 2 agências e confere que a `dim_cliente` devolve só essas; depois restaura e confere que voltam todas;
5. confere as tags `pii` e as políticas ABAC da Bronze.

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance/test_etapa_4.py -m acceptance -s
```

Resultado: localmente (membro do grupo) 5 testes passaram e 1 foi pulado; no CD (service principal, fora do grupo, execução 50696913650) também 5 passaram e 1 foi pulado. O teste pulado em cada lado é o que só vale para o outro lado, então juntas as duas execuções cobrem os 6.

Evidência: [docs/evidencias/etapa-4.md](../evidencias/etapa-4.md).

## Como explicar numa entrevista

"Na etapa de otimização, eu primeiro montei uma medição confiável: a Gold real copiada com fator de escala para 95 milhões de linhas, mantendo o layout de arquivos que o pipeline gera. Cada consulta rodava 5 vezes, com as métricas lidas pela Query History API e o cache de resultados comprovadamente fora. A consulta mais lenta era inadimplência por produto e segmento. O query profile mostrou um shuffled hash join entre o fato do mês e uma dimensão SCD 2 de 6 milhões de versões, só para trazer o segmento. Testei o que todo mundo testa primeiro: liquid clustering (ajudou outras consultas, não essa), estatísticas, clustering da dimensão e broadcast forçado (piorou, porque montar a cópia custou mais que o shuffle). O gargalo era de modelo: como o fato é um snapshot periódico e a versão do cliente já era resolvida na escrita, passei a gravar o segmento da data de referência no fato. A consulta caiu 25% no tempo e de 632 MB para 10 MB lidos. Na governança, máscaras de CPF e renda e um filtro por agência na dimensão de cliente, ABAC por tag nas camadas internas, e o cuidado de deixar a identidade do pipeline fora das políticas, para ele não gravar dados já mascarados."

## Perguntas que podem cair

1. **Liquid clustering ou partição?** Clustering: chaves mutáveis sem reescrever, sem partições pequenas, `OPTIMIZE` incremental. Partição só para tabelas muito grandes, com uma coluna de baixa cardinalidade que todo filtro usa.
2. **Por que o broadcast piorou?** O lado "pequeno" tinha 6 milhões de linhas. Montar e distribuir a cópia custou mais que o shuffle. Broadcast é para dimensões realmente pequenas.
3. **O que é data skipping?** Pular arquivos pelo mínimo e máximo de cada coluna guardados no log do Delta. Clustering aumenta a chance de pular.
4. **Diferença entre máscara de coluna e view dinâmica?** A máscara fica na tabela e vale para qualquer consulta. A view protege só quem usa a view, e a tabela base continua acessível para quem tem `SELECT` nela.
5. **Por que a identidade do pipeline fica no `EXCEPT` da política ABAC?** Porque o pipeline leria os dados mascarados e os gravaria assim na tabela de destino, de forma permanente.
6. **O dono da tabela vê o dado sem máscara?** Não: máscara e filtro valem para o dono também (testado).
7. **O que o VACUUM apaga e o que isso tem a ver com time travel?** Arquivos fora da retenção (7 dias aqui). Depois dele, não dá para voltar a versões mais antigas que a janela.
8. **Como você sabe que a medição não veio do cache?** Cada execução tem `result_from_cache = false` na Query History, e o teste de aceite confere.

## Para fixar (opcional)

1. Rode a q5 com e sem o clustering e compare `pruned_files_count` (`tools/perf/benchmark.py layout --cluster-by none` numa cópia nova).
2. Escreva uma máscara de renda que devolva a faixa (até 2 mil, 2 a 5 mil, mais de 5 mil) e discuta se ela vaza informação.
3. Acrescente na `acesso_agencia` uma linha sua com a agência 0003 e veja a `dim_cliente` mudar; depois apague a linha.
