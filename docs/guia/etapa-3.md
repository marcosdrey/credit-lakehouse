# Etapa 3 — Gold e orquestração

## Em uma frase

A etapa 3 transforma a Silver em respostas de negócio: um **modelo em estrela** (Kimball), três **produtos de dados** com contrato (carteira por safra, inadimplência acima de 90 dias e provisão de perda esperada) e uma **reconciliação** que confere a carteira calculada contra as fontes externas, tudo num **único Lakeflow Job** que pode falhar e ser reparado sem duplicar nada. Ela existe porque números de crédito só valem alguma coisa se alguém consegue provar que eles batem com as fontes, e porque um pipeline de produção falha: o que importa é como ele se recupera.

## O desenho

O job diário, com as tarefas na ordem em que rodam:

```mermaid
flowchart LR
    ddl --> simular
    simular --> extrair_lakebase --> pipeline
    simular --> ingerir_arquivos --> pipeline
    pipeline --> gold_incremental --> testes_qualidade
```

O que cada parte da Gold lê e escreve:

```mermaid
flowchart LR
    subgraph Silver["schema silver"]
        H[(clientes_historico<br/>SCD 2, AUTO CDC)]
        S[(contratos · parcelas<br/>pagamentos)]
        F[(scr_mercado_mensal<br/>bureau_mensal<br/>+ quarentenas)]
    end
    subgraph Pipeline["pipeline credit-lakehouse-silver-gold (gold.py, materialized views)"]
        DC[dim_cliente]
        DP[dim_produto]
        DT[dim_tempo]
        DS[dim_safra]
        FP[fct_pagamentos]
    end
    subgraph Task["tarefa gold_incremental (PySpark + MERGE por mês afetado)"]
        FC[(fct_carteira_mensal)]
        P1[(carteira_por_safra)]
        P2[(inadimplencia_over90)]
        P3[(provisao_perda_esperada)]
        R[(reconciliacao)]
        PR[(parametros_risco)]
        CT[(_controle_gold)]
    end
    H --> DC
    S --> DT & DS & FP
    DC --> FP
    DC & DP & S --> FC
    FC --> P1 & P2 & P3 & R
    PR --> P3
    F --> R
    FC -. marca d'água .-> CT
    Q{{testes_qualidade<br/>contracts/*.yml}}
    P1 & P2 & P3 & R --> Q
```

A estrela:

```mermaid
erDiagram
    dim_cliente ||--o{ fct_carteira_mensal : sk_cliente
    dim_produto ||--o{ fct_carteira_mensal : sk_produto
    dim_safra   ||--o{ fct_carteira_mensal : sk_safra
    dim_tempo   ||--o{ fct_carteira_mensal : sk_tempo
    dim_cliente ||--o{ fct_pagamentos : sk_cliente
    dim_produto ||--o{ fct_pagamentos : sk_produto
    dim_safra   ||--o{ fct_pagamentos : sk_safra
    dim_tempo   ||--o{ fct_pagamentos : sk_tempo

    fct_carteira_mensal {
        string contrato_id "dimensão degenerada"
        string mes_referencia "chave com contrato_id"
        decimal saldo_devedor
        decimal saldo_vencido
        int dias_atraso
        int estagio_risco
    }
    fct_pagamentos {
        string pagamento_id "dimensão degenerada"
        decimal valor_pago
        int dias_atraso_pagamento
    }
    dim_cliente {
        bigint sk_cliente "xxhash64(cliente_id, valido_de)"
        int cliente_id
        string segmento
        timestamp valido_de
        timestamp valido_ate
    }
    dim_produto { int sk_produto "1 a 4, -1 desconhecido" }
    dim_safra { int sk_safra "yyyymm" }
    dim_tempo { int sk_tempo "yyyymmdd" }
```

## Os conceitos

### Modelo dimensional (Kimball): fato, dimensão, grão

**O que é.** É o jeito clássico de organizar um data warehouse para análise, descrito por Ralph Kimball em *The Data Warehouse Toolkit*. As tabelas se dividem em dois tipos:

- **Fato**: guarda **medidas** de um evento ou de uma fotografia do negócio (saldo devedor, valor pago). Tem muitas linhas e poucas colunas de texto.
- **Dimensão**: guarda o **contexto** das medidas (quem é o cliente, que produto, que mês). Tem poucas linhas e muitas colunas descritivas.

O fato fica no meio e as dimensões em volta, como uma estrela (o diagrama acima). Uma consulta típica junta o fato com algumas dimensões e agrega: "saldo por segmento e produto em março".

**O grão** é a frase que diz o que **uma linha** do fato representa. É a primeira decisão do modelo, porque tudo depende dela: o que pode ser somado, quais dimensões se ligam ao fato e qual é a chave. No projeto (ADR 0008):

- `fct_carteira_mensal`: **uma linha por contrato por mês de referência fechado** em que o contrato tem saldo devedor no último dia do mês. É um fato do tipo *fotografia periódica* (periodic snapshot): mostra o estado da carteira no fechamento de cada mês.
- `fct_pagamentos`: **uma linha por pagamento válido**. É um fato *transacional*: cada evento vira uma linha.

**Por que o grão importa, com um exemplo.** Se a `fct_carteira_mensal` tivesse uma linha por parcela, somar `saldo_devedor` por contrato daria o saldo certo, mas contar linhas daria o número de parcelas, não de contratos. Com o grão "contrato × mês", `count(*)` conta contratos e `sum(saldo_devedor)` soma saldos sem risco de dupla contagem dentro de um mês. Somar o saldo **através** dos meses não faz sentido (é uma fotografia, não um fluxo). Essa é a regra de ouro das medidas *semiaditivas*.

**Dimensão degenerada.** `contrato_id` e `pagamento_id` ficam no fato sem tabela de dimensão própria: são identificadores sem atributos que valham uma dimensão. O Kimball chama isso de dimensão degenerada.

**Onde está no projeto.** Grão e dimensões: `docs/adr/0008-modelo-dimensional-da-gold.md`. Colunas e comentários: `src/credit_lakehouse/gold/schemas.py`.

**Doc.** Não há página da Databricks para o conceito. A referência é o livro do Kimball (3ª edição). A Databricks tem um artigo de boas práticas de modelagem dimensional no blog, mas ele não foi usado aqui.

### Chave substituta (surrogate key) e membro desconhecido

**O que é.** Uma chave **sem significado de negócio**, criada pelo warehouse, que identifica uma linha da dimensão. Ela se opõe à **chave natural** (o `cliente_id` do core).

**Para que serve.** Numa dimensão SCD tipo 2, o mesmo cliente tem várias linhas, uma por versão. O `cliente_id` repete, então ele não serve como chave da dimensão. A chave substituta identifica **a versão**, e o fato guarda essa chave: assim, cada linha do fato aponta para o cliente **como ele era** naquele momento.

**Como funciona no projeto.** A `sk_cliente` é `xxhash64(cliente_id, valido_de)`, um hash de 64 bits do cliente com o início da versão:

```python
# src/credit_lakehouse/gold/transforms.py
def customer_version_key(cliente_id: Column, valid_from: Column) -> Column:
    return F.xxhash64(cliente_id, valid_from)
```

Por que hash e não uma coluna `IDENTITY` (número sequencial gerado pelo Delta): a `dim_cliente` é uma materialized view que o motor pode recalcular do zero, e um sequencial mudaria de número a cada recálculo, quebrando os fatos já gravados. O hash é **determinístico**: a mesma versão recebe a mesma chave em qualquer ambiente e em qualquer recálculo. E o `valido_de` de uma versão nunca muda. Uma mudança fora de ordem só fecha a versão anterior mais cedo, como a etapa 2 provou no teste de integração.

As outras chaves são "inteligentes" e estáveis: `sk_tempo = 20240131` (yyyymmdd), `sk_safra = 202401` (yyyymm) e `sk_produto` fixo no catálogo (`src/credit_lakehouse/gold/catalog.py`).

**Membro desconhecido.** Cada dimensão tem uma linha com chave `-1` ("Desconhecido"). Se um fato não encontra a dimensão (um produto novo, por exemplo), ele recebe `-1` em vez de `NULL`. Um join comum (inner join) não perde a linha, e o problema fica visível num `GROUP BY`. O contrato `inadimplencia_over90` tem a regra `nenhum_contrato_sem_produto`, que falha se aparecer `DESCONHECIDO`.

### Por que o fato liga à versão da dimensão vigente no mês

**O problema.** A cliente 1 tinha renda de R$ 8.000 (segmento Varejo) até 15/03/2024, quando a renda subiu para R$ 12.000 e ela virou Prime. A pergunta "quanto do Varejo estava inadimplente em fevereiro?" precisa contá-la como **Varejo** em fevereiro e como **Prime** em março. Se o fato ligasse à versão **atual**, fevereiro seria reescrito como Prime e o relatório de fevereiro mudaria toda vez que um cliente mudasse de faixa.

**A solução: o join por período de vigência** (point-in-time join):

```python
# src/credit_lakehouse/gold/transforms.py, with_customer_version
day_after = F.date_add(F.col(on_date), 1).cast("timestamp")
cond = (
    (F.col("cliente_id") == F.col("_dim_cliente_id"))
    & (F.col("valido_de") < day_after)
    & (F.col("valido_ate").isNull() | (F.col("valido_ate") >= day_after))
)
```

Linha a linha:
- `day_after`: o instante 00:00 do dia seguinte à data de referência. Para 29/02, é 01/03 00:00. Usar o dia seguinte faz a versão ser a vigente **no fim** do dia 29, inclusive se ela começou às 9h do dia 29.
- `valido_de < day_after`: a versão já tinha começado no fim do dia.
- `valido_ate IS NULL OR valido_ate >= day_after`: a versão ainda não tinha terminado (`NULL` é a versão atual).
- O join é `left` e depois `coalesce(sk, -1)`: sem versão vigente, cai no membro desconhecido.

Com os dados do exemplo, fevereiro (29/02) liga à versão `sk=11` (Varejo) e março (31/03) liga à `sk=12` (Prime). O teste `test_fact_links_the_customer_version_valid_at_the_month_end` (`tests/unit/test_gold_transforms.py`) verifica exatamente isso.

### A regra "aberto no fim do mês"

A medida central de tudo é o **saldo devedor no último dia do mês**. Uma parcela do contrato *c* entra no saldo do mês que termina no dia *M* quando:

1. *c* foi contratado até *M*;
2. *c* não foi renegociado até *M* (a regra 8 move o saldo para o contrato novo, que aponta para *c* em `contrato_origem_id`);
3. não existe pagamento da parcela com `data_pagamento <= M`.

O item 3 usa a **data do pagamento**, não o dia em que ele chegou ao core. É isso que faz um pagamento atrasado (regra 12) mudar um mês já fechado quando chega: ele tem data de 29/02, mas só aparece em 03/03.

```python
# src/credit_lakehouse/gold/transforms.py, open_installments
return (
    c.join(months, F.col("data_origem") <= m)
    .where(F.col("renegociado_em").isNull() | (F.col("renegociado_em") > m))
    .join(p, "contrato_id")
    .where(F.col("pago_em").isNull() | (F.col("pago_em") > m))
)
```

- `c.join(months, data_origem <= m)`: cada contrato se repete em cada mês desde a contratação (um *range join*).
- `renegociado_em`: a menor `data_origem` dos contratos filhos. Se o contrato foi renegociado até o fim do mês, ele sai.
- `p` traz as parcelas com `pago_em`, a menor data de pagamento de cada parcela.
- O último `where` deixa só as parcelas ainda não pagas no fim do mês.

Depois, `contract_month_balances` agrega por contrato e mês: soma da amortização (saldo), soma das vencidas (`data_vencimento < M`), dias desde a vencida mais antiga, faixa de atraso (regra 7) e estágio (regra 9).

### MERGE incremental por mês afetado

**O problema.** A lição do projeto anterior: "Silver e Gold sobrescrevendo tudo a cada execução, sem MERGE incremental". Sobrescrever tudo é caro, apaga a história de quando cada linha mudou e, num erro no meio, pode deixar a tabela vazia.

**O que é MERGE.** Um comando Delta que compara uma origem com o destino por uma chave e, numa única transação, atualiza o que casou, insere o que é novo e, com `WHEN NOT MATCHED BY SOURCE`, apaga o que sumiu da origem (Databricks Runtime 12.2 LTS ou mais novo). Doc: https://docs.databricks.com/aws/en/delta/merge

**Como o projeto usa.** A tarefa `gold_incremental` (`src/credit_lakehouse/gold/incremental.py`) calcula primeiro **quais meses mudaram**:

```python
def plan_months(closed, last_processed, late, recompute_all):
    if recompute_all:
        return closed, []
    new = [m for m in closed if last_processed is None or m > last_processed]
    redo = sorted({m for m in late if m in closed and m not in new})
    return new, redo
```

- `closed`: os meses fechados até a data de corte (o último dia simulado que a Silver conhece).
- `new`: meses fechados que ainda não foram processados (o `ultimo_mes_fechado` da marca d'água).
- `late`: o `mes_reprocessar` de cada pagamento que chegou à Silver **depois da marca d'água**. A Silver marca esse campo quando o pagamento chegou depois do fechamento do seu mês (etapa 2).
- `redo`: os meses que precisam ser refeitos por causa desses pagamentos.

Depois, cada tabela mensal recebe um MERGE como este (gerado por `merge_statement`):

```sql
MERGE INTO gold.fct_carteira_mensal AS t
USING _src_fct_carteira_mensal AS s
  ON t.contrato_id = s.contrato_id AND t.mes_referencia = s.mes_referencia
WHEN MATCHED AND (NOT (t.saldo_devedor <=> s.saldo_devedor) OR ...) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.mes_referencia IN ('2024-02') THEN DELETE
```

- `WHEN MATCHED AND (... mudou ...)`: só regrava a linha que mudou de verdade. `<=>` é a igualdade que trata `NULL = NULL` como verdadeiro.
- `WHEN NOT MATCHED BY SOURCE AND mes IN (...)`: um contrato que tinha saldo em fevereiro e não tem mais (o pagamento atrasado quitou a última parcela) é apagado, **mas só nos meses que estão sendo refeitos**. Janeiro fica intacto.

**A marca d'água anda por último.** A tarefa só grava o novo `marca_dagua` em `gold._controle_gold` depois de gravar todas as tabelas. Se ela morrer no meio, a próxima tentativa encontra a marca antiga, calcula os mesmos meses e refaz os mesmos MERGEs. Como o MERGE por chave é idempotente (rodar duas vezes dá o mesmo resultado que rodar uma), nada duplica. É o mesmo padrão da extração da etapa 1.

### Produtos de dados e contratos de dados

**Produto de dados** é uma tabela pensada para um consumidor (uma área, um dashboard, um modelo), com dono, propósito, qualidade garantida e frequência de atualização, em vez de "uma tabela qualquer na Gold". **Contrato de dados** é o documento versionado que formaliza essa promessa: o schema (colunas, tipos, chave), as regras de qualidade, o dono e a frequência. O consumidor confia no contrato. O produtor não pode quebrá-lo sem mudar a versão.

O contrato real de `carteira_por_safra` (`contracts/carteira_por_safra.yml`, resumido):

```yaml
produto: carteira_por_safra
versao: 1.0.0
dono: Time de dados de crédito (credit-lakehouse)
pergunta: Como cada safra de concessão se comporta ao longo dos meses?
frequencia: Diária (job credit-lakehouse-daily); só meses fechados, refeitos quando chega pagamento atrasado
chave: [safra, mes_referencia]
colunas:
  - {nome: safra, tipo: STRING, obrigatoria: true, descricao: "Safra, yyyy-MM"}
  - {nome: saldo_devedor, tipo: "DECIMAL(18,2)", obrigatoria: true, descricao: "Saldo devedor em R$"}
  # ...
regras:
  - nome: soma_igual_a_fct_carteira_mensal
    descricao: A soma dos saldos de cada mês é igual à da fct_carteira_mensal no mesmo mês
    sql: |
      SELECT count(*) FROM (...) p FULL JOIN (...) f USING (mes_referencia)
      WHERE NOT (p.s <=> f.s)
  - nome: pct_over90_entre_0_e_100
    expressao: pct_over90 BETWEEN 0 AND 100
```

**O teste é genérico.** `src/credit_lakehouse/quality/contracts.py` lê cada YAML e gera SQLs que devolvem **o número de violações**:

| Verificação | De onde vem | O que conta |
|---|---|---|
| `schema` | `colunas` | colunas que faltam ou têm outro tipo (via `information_schema.columns`) |
| `nao_vazia` | sempre | 1 se a tabela está vazia |
| `chave_unica` | `chave` | grupos da chave com mais de uma linha (duplicação depois de um reparo) |
| `obrigatorias` | `obrigatoria: true` | linhas com nulo numa coluna obrigatória |
| regra com `expressao` | `regras` | linhas em que a expressão não é verdadeira |
| regra com `sql` | `regras` | o que a consulta devolver |

Zero violações = passou. A mesma função roda na tarefa `testes_qualidade` do job (pelo Spark) e em `tests/data_quality/test_contracts.py` (pelo SQL warehouse). Uma regra nova no YAML passa a ser testada sem nenhuma linha de código. Um teste unitário (`test_each_product_and_the_reconciliation_have_a_contract_matching_the_schema`) garante que o contrato e o schema declarado no código não se descolam.

**Doc.** A Databricks não tem uma página sobre "contrato de dados" (não confirmei uma). O formato aqui é próprio, inspirado no Open Data Contract Standard.

### PD × LGD × EAD: a provisão didática

> **Aviso:** é um cálculo **didático**. PD e LGD são parâmetros fixos por faixa de atraso, não saem de um modelo de risco estimado com histórico. Nenhum número aqui vem de um banco real.

A **perda esperada** de um contrato é:

`perda esperada = PD × LGD × EAD`

- **EAD** (*exposure at default*, exposição no default): quanto o banco perde se o cliente parar de pagar hoje. Aqui, o saldo devedor no fim do mês.
- **PD** (*probability of default*): a chance de o cliente entrar em default (no projeto, mais de 90 dias de atraso) no horizonte considerado.
- **LGD** (*loss given default*, perda dado o default): a fração da exposição que não se recupera se houver default (cobrança, garantias e acordos recuperam o resto).

A Resolução CMN 4.966 (que adota a lógica do IFRS 9 no Brasil) classifica os ativos em **estágios**: 1 (sem aumento significativo de risco), 2 (aumento significativo) e 3 (ativo problemático). O projeto usa a regra didática da regra 9: até 30 dias = estágio 1; 31 a 90 = estágio 2; acima de 90 = estágio 3.

Os parâmetros ficam em `src/credit_lakehouse/gold/parametros_risco.csv`, carregado na tabela `gold.parametros_risco`, e **não** no código:

| faixa_atraso | estágio | PD | LGD |
|---|---|---|---|
| EM_DIA | 1 | 0,02 | 0,45 |
| 1-30 | 1 | 0,08 | 0,45 |
| 31-60 | 2 | 0,25 | 0,50 |
| 61-90 | 2 | 0,45 | 0,55 |
| 90+ | 3 | 1,00 | 0,60 |

**Exemplo numérico.** Um crédito pessoal com saldo de R$ 500,00 e 21 dias de atraso está na faixa 1-30 (estágio 1): `0,08 × 0,45 × 500,00 = R$ 18,00` de perda esperada. Se ele passar de 90 dias: `1,00 × 0,60 × 500,00 = R$ 300,00`. O teste `test_products_aggregate_the_fact` confere o primeiro caso.

`expected_loss_product` agrega por mês, produto, estágio e faixa: soma a EAD do grupo e multiplica por PD e LGD da faixa. O contrato confere `perda_esperada = round(ead * pd * lgd, 2)`, EAD ≥ 0 e estágio em {1, 2, 3}.

### Reconciliação entre fontes: a prova de confiança nos números

**O que é.** Comparar o mesmo número calculado por dois caminhos independentes. Aqui, a carteira que a Gold calculou a partir do core (contratos, parcelas, pagamentos) contra o que o `scr_mercado_mensal` (o "registro de mercado", fictício) diz sobre cada cliente no mesmo mês, e contra a restrição do `bureau_mensal`.

**Por que isso dá confiança.** Um teste unitário prova que o código faz o que o programador pensou. A reconciliação prova que o resultado bate com **outra fonte**, que não sabe nada do nosso código. Se ela fecha em 100%, ou se cada diferença tem uma explicação conhecida, um auditor ou um gestor pode confiar nos números.

**Como funciona** (`reconciliation` em `transforms.py`). Para cada cliente e mês, a função faz um *full join* entre a Gold agregada por cliente e o SCR e compara saldo, saldo vencido e dias de atraso. Ela também confere se "mais de 90 dias na Gold" é igual a "restrição no bureau". O resultado é um status:

| status | quando | motivo |
|---|---|---|
| `FECHADO` | tudo bate | — |
| `EXPLICADO` | diferença positiva (Gold > SCR) até 5 dias depois do fechamento | `PAGAMENTO_APOS_FECHAMENTO_PENDENTE`: o cliente pagou no fim do mês, o SCR já sabe, o core ainda não |
| `EXPLICADO` | carteira bate, mas a linha do bureau caiu na quarentena (data inválida) | `BUREAU_EM_QUARENTENA` |
| `EXPLICADO` | cliente sem linha no SCR porque ela caiu na quarentena | `SCR_EM_QUARENTENA` |
| `DIVERGENTE` | qualquer outra diferença | — (é **falha**: a regra `nenhuma_diferenca_sem_motivo` derruba o job) |

**Por que 5 dias.** Pela regra 12 do gerador (`generator/dirt.py`), só um pagamento feito nos últimos 3 dias do mês pode atrasar, e ele chega no máximo 5 dias depois do fim do mês. Passado esse prazo, uma diferença não tem mais essa desculpa: o pagamento já deveria ter chegado e o mês já deveria ter sido refeito. O teste `test_a_late_posting_older_than_the_window_is_a_divergence` prova que, com a data de corte em 20/03, a mesma diferença vira `DIVERGENTE`.

**O ciclo completo, no teste de aceite:** no fechamento de fevereiro (data de corte 29/02), 7 clientes têm pagamento feito em fevereiro que ainda não chegou ao core. Eles aparecem como `EXPLICADO`. Nos 5 dias seguintes, os pagamentos chegam, a tarefa refaz **só fevereiro**, e fevereiro passa a fechar.

### Lakeflow Jobs: tarefas, dependências, parâmetros

**O que é.** O orquestrador da Databricks (o antigo Workflows). Um job é um grafo de **tarefas** (wheel Python, pipeline, notebook, SQL...) ligadas por `depends_on`. Doc: https://docs.databricks.com/aws/en/jobs/

**No projeto** (`resources/daily.job.yml`):
- `extrair_lakebase` e `ingerir_arquivos` dependem só de `simular` e rodam **em paralelo**. A Free Edition permite até 5 tarefas simultâneas.
- `pipeline` espera as duas. `gold_incremental` espera o pipeline. `testes_qualidade` espera a Gold.
- **Parâmetros do job** (`seed`, `days`, `silver_schema`, `recalcular_tudo`, `falhar_apos`...) chegam às tarefas como `{{job.parameters.nome}}`. É assim que os testes apontam o job para o sandbox e forçam uma falha.
- `max_concurrent_runs: 1`: duas execuções nunca se sobrepõem. A Free Edition também só permite um pipeline ativo por tipo.

### Retries, timeout e notificação

- **Retries** (`max_retries`, `min_retry_interval_millis`): a tarefa que falha é tentada de novo depois do intervalo. Serve para falhas passageiras (o compute do Lakebase acordando, a coluna nova do Auto Loader). O intervalo conta do início da tentativa que falhou até o início da próxima. `testes_qualidade` tem `max_retries: 0` de propósito: uma regra de qualidade quebrada não se conserta sozinha. Doc: https://docs.databricks.com/aws/en/jobs/configure-task
- **Timeout** (`timeout_seconds`): a tarefa é cancelada se passar do tempo. Com retries, o timeout vale **para cada tentativa** (doc acima). O job inteiro também tem `timeout_seconds: 14400` (4 horas).
- **Notificação** (`email_notifications.on_failure`): e-mail quando a execução falha. O endereço é a variável `alert_email` do bundle, nunca fixa no código. A doc avisa que a notificação do job não dispara a cada retry de tarefa, só quando a execução falha. Doc: https://docs.databricks.com/aws/en/jobs/notifications
- **Agendamento**: `schedule` diário às 6h (horário de Brasília). O `pause_status` vem da variável `schedule_pause_status`: `PAUSED` nos dois ambientes desde a `v1.0.0`, por decisão do Marcos, para poupar a cota da Free Edition (o Lakebase fica 24 h ligado após cada uso). Numa conta paga, prod usaria `UNPAUSED`. O `mode: development` do bundle já pausa todos os agendamentos de qualquer forma. Doc: https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes

### Reparo de execução (repair run)

**O que é.** Quando uma execução falha, o **Repair run** roda de novo **só as tarefas que não tiveram sucesso** (falhou, cancelada, pulada) e as que dependem delas, aproveitando o que já deu certo. Cada tarefa reparada roda do início, com as configurações **atuais** do job, e os parâmetros passados no reparo substituem os anteriores. Doc: https://docs.databricks.com/aws/en/jobs/repair-job-failures

**Por que precisa de idempotência.** A doc avisa: se a tarefa não for idempotente, o reparo pode duplicar dados. No projeto, `simular`, `extrair_lakebase` e `pipeline` não rodam de novo no reparo, porque já tinham dado certo. `gold_incremental` roda do zero, mas refaz os mesmos meses com MERGE, então nada duplica.

Pela SDK (como o teste faz):

```python
w.jobs.repair_run(
    failed.run_id,
    rerun_all_failed_tasks=True,  # as tarefas que falharam
    rerun_dependent_tasks=True,  # e as que dependem delas
    job_parameters={**params, "falhar_apos": "nenhum"},  # corrige o parâmetro
).result()
```

## Como o código funciona

### 1. O pipeline ganhou um segundo arquivo (`src/pipelines/gold.py`)

O mesmo pipeline agora tem duas bibliotecas, `silver.py` e `gold.py` (`resources/silver.pipeline.yml`). O motor monta um grafo só e descobre sozinho que `dim_cliente` depende de `silver.clientes_historico`:

```python
@dp.materialized_view(
    name=gold(G.DIM_CLIENTE.name), comment=G.DIM_CLIENTE.comment, schema=G.DIM_CLIENTE.ddl()
)
def dim_cliente():
    versions = GT.customer_versions(read(silver("clientes_historico")))
    unknown = GT.unknown_row(spark, G.DIM_CLIENTE, {"sk_cliente": C.UNKNOWN_KEY, ...})
    return conform(versions, cols(G.DIM_CLIENTE)).unionByName(unknown)
```

- `@dp.materialized_view`: declara uma MV. O motor decide quando e como recalcular (de forma incremental quando consegue).
- `customer_versions`: renomeia `__START_AT` e `__END_AT` (os nomes do AUTO CDC) para `valido_de` e `valido_ate`, cria `versao_atual` e a `sk_cliente`.
- `unknown_row`: uma linha com `-1` e nulos, com os mesmos tipos da tabela, criada só com funções nativas.
- `conform` (da etapa 2): seleciona as colunas na ordem e com os tipos declarados.

### 2. A tarefa `gold_incremental` (`src/credit_lakehouse/gold/incremental.py`)

`run()` segue cinco passos:

1. `risk_parameters()`: MERGE do CSV na `parametros_risco` (a condição de delete é `true`, porque o CSV é a fonte inteira).
2. `cutoff()`: a data de corte é o maior `updated_at` que a Silver conhece. O relógio vive no core, não aqui.
3. `watermark()` e `late_months()`: a marca d'água atual e os meses dos pagamentos atrasados que chegaram depois dela. `plan_months` decide os meses novos e os refeitos.
4. Para esses meses: fato → MERGE → produtos e reconciliação → MERGE. O parâmetro `--fail-after fct_carteira_mensal` levanta um erro de propósito depois do fato, para o teste de reparo.
5. `save_watermark()`: só no fim.

### 3. O sandbox de teste (`tests/sandbox.py`)

O teste de ponta a ponta precisa rodar o código **do PR**, mas o deploy de dev ainda tem o código da `main`. O sandbox faz o papel do `bundle deploy` em lugares próprios:

1. `uv build` gera o wheel. O wheel e o `src/` sobem para uma pasta do workspace.
2. O job e o pipeline saem da configuração **resolvida** do bundle (`databricks bundle validate -t dev -o json`). Assim, tarefas, retries e timeouts são os de verdade.
3. O pipeline e o job do sandbox são criados uma vez e **atualizados** a cada execução (`pipelines.update`, `jobs/reset`).
4. Os dados são **esvaziados**, não apagados: `TRUNCATE` nas tabelas do Lakebase e nas tabelas Delta, remoção dos arquivos e checkpoints e um *full refresh* do pipeline.

Por que esvaziar e não apagar: veja "O que deu errado" abaixo.

## As decisões

| Decisão | Alternativas | Escolha e motivo | ADR |
|---|---|---|---|
| Onde fica cada tabela da Gold | tudo em MVs; tudo em PySpark; um segundo pipeline | Dimensões e `fct_pagamentos` em MVs (funções puras da Silver). Fato mensal, produtos e reconciliação em PySpark com MERGE, porque só aí dá para escolher **quais meses** refazer e guardar uma marca d'água | [0008](../adr/0008-modelo-dimensional-da-gold.md) |
| Chave substituta da `dim_cliente` | `IDENTITY`; sequência; hash | `xxhash64(cliente_id, valido_de)`: estável entre recálculos e ambientes | 0008 |
| Onde fica o SCD 2 | manter o AUTO CDC na `gold.dim_cliente`; colocar coluna gerada | Mover o AUTO CDC para `silver.clientes_historico` e fazer a `dim_cliente` uma MV com chave e membro desconhecido. A dimensão fica "de Kimball", e a tabela técnica do AUTO CDC fica na Silver | 0008 |
| PD e LGD | constantes no código; tabela de parâmetros | CSV versionado → `gold.parametros_risco`. Muda sem mexer no código, e o consumidor vê os parâmetros usados | — |
| Testes de qualidade | um teste por produto; Lakeflow expectations na Gold | Contrato YAML + verificação genérica. As regras são do contrato, não do código, e rodam no job e no pytest | — |
| Como testar o job inteiro no CI | usar o deploy de dev; deploy num target `ci`; sandbox | Sandbox persistente a partir do código local. Não mexe no dev, não gasta Volume novo e mantém a cota de tabelas estável | — |

## O que deu errado e como foi resolvido

- **Cota de 500 tabelas do metastore.** O primeiro teste de ponta a ponta falhou em `extrair_lakebase` com `UC_RESOURCE_QUOTA_EXCEEDED: Cannot create 1 Table(s) in Metastore (estimated count: 504, limit: 500)`. A Free Edition limita o metastore inteiro, somando todos os projetos da conta. A API de cotas (`w.resource_quotas.list_quotas()`) mostrou duas coisas: um schema de pipeline conta também as tabelas internas (o Silver de dev aparece com 13 tabelas e conta 33), e havia 7 schemas `tmp_accept_*` esquecidos no Lakebase por testes antigos que falharam (6 tabelas cada). Com a autorização do Marcos, os 7 foram apagados e a contagem caiu para 337. **Mudança de desenho:** o sandbox passou de "criar e apagar a cada teste" para **persistente e esvaziado**, então o número de tabelas não muda de uma execução para outra. Não confirmei se tabelas apagadas continuam contando por um tempo.
- **A barreira de qualidade não barrava.** Na primeira rodada completa, a tarefa `testes_qualidade` encontrou 3 violações, imprimiu `FALHOU`... e terminou verde. Uma `python_wheel_task` chama a função de entrada e **ignora o valor que ela devolve**, então o `return 1` não fazia nada. Agora a função lança `QualityCheckError`, e um teste unitário garante isso. Lição: um teste de qualidade só vale se alguém já o viu falhar.
- **Cliente sem versão vigente (`sk_cliente = -1`).** As 3 violações eram contratos de janeiro de clientes que mudaram de cadastro em fevereiro, **antes** da primeira carga do pipeline (o teste simula 41 dias de uma vez). O histórico SCD 2 só começa quando o pipeline vê o cliente, então a única versão começava em fevereiro e janeiro ficava sem dono. A correção segue o Kimball: a **primeira** versão de cada cliente vale desde o `data_cadastro`. A chave substituta continua sendo o hash do início original, então não muda. Na operação diária isso quase não acontece, porque cada dia é extraído, mas acontece em qualquer carga inicial.
- **A SDK lança exceção quando uma tarefa falha.** `w.jobs.run_now_and_wait` trata o estado `INTERNAL_ERROR` (que é o que o job mostra quando uma tarefa falha e as seguintes são puladas) como erro, e o teste parava antes do reparo. O teste agora inicia a execução e espera o fim por conta própria (`run_and_wait_any`).
- **O CD quebrou duas vezes depois do merge, em casos que os testes não cobriam.** (1) No deploy de dev, que já existia, o pipeline recusou trocar a `dim_cliente` de streaming table para materialized view (`CANNOT_CHANGE_DATASET_TYPE`). Foi preciso apagar a tabela antiga, com autorização do Marcos, para o pipeline recriá-la. (2) O mundo simulado de dev estava em 05/01/2024, sem nenhum mês fechado: a Gold não criava as tabelas e a qualidade falhava por não encontrá-las. Agora a `gold_incremental` cria as tabelas vazias logo de início, e cada contrato declara `nao_vazia_se`. **Lição:** além do caso feliz com dados, teste a mudança num ambiente que **já existe** (migração) e num ambiente **vazio** (primeiro dia).
- **A `dim_cliente` mudou de tipo.** Na etapa 2 ela era a tabela do AUTO CDC (streaming table). Agora é uma MV, e o histórico SCD 2 foi para `silver.clientes_historico`. Os testes da etapa 2 passaram a ler `clientes_historico`.

## Como provar que funciona

**Pronto quando:** a reconciliação fecha em 100% (ou cada diferença é explicada por uma regra conhecida), e reparar uma execução do job não duplica dados.

`tests/acceptance/test_etapa_3.py` roda no sandbox:

1. 41 dias (20/01 → 29/02): a reconciliação de fevereiro explica cada diferença como pagamento pendente, e os clientes pendentes são exatamente os que o gerador previu para a seed.
2. Mais 5 dias: a tarefa refaz **só fevereiro** (`meses_reprocessados == ["2024-02"]`) e fevereiro fecha.
3. Os dias de março com `falhar_apos=fct_carteira_mensal`: `gold_incremental` falha (inclusive nos retries) e o reparo roda só ela e `testes_qualidade`.
4. Um recálculo do zero de todos os meses dá a **mesma impressão digital** da Gold reparada: contagem de linhas e soma de um hash de cada linha, por tabela.
5. Todas as verificações dos contratos passam.

```bash
DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run pytest tests/acceptance/test_etapa_3.py -m acceptance -s
```

Outros testes desta etapa:

```bash
uv run pytest tests/unit                                                     # puros + Spark (Databricks Connect)
uv run pytest tests/integration/test_end_to_end.py -m integration -s        # o mesmo que o CI roda
uv run pytest tests/data_quality -m data_quality                            # contratos na Gold publicada
```

A evidência está em `docs/evidencias/etapa-3.md`.

## Como explicar numa entrevista

"Na camada Gold do meu projeto de crédito, eu modelei uma estrela de Kimball. O fato principal é uma fotografia mensal da carteira, com grão de contrato por mês fechado, e ele liga cada contrato à versão do cliente vigente no fim do mês, através de uma chave substituta sobre uma dimensão SCD tipo 2. Em cima disso tem três produtos de dados com contrato em YAML: carteira por safra, inadimplência over 90 e uma provisão didática PD × LGD × EAD.

O ponto difícil era o pagamento que chega depois do fechamento do mês. Em vez de recalcular tudo todo dia, a tarefa descobre quais meses foram afetados (os recém-fechados e os meses desses pagamentos atrasados) e reescreve só esses meses com MERGE, inclusive apagando o que deixou de existir com `WHEN NOT MATCHED BY SOURCE`. A marca d'água só anda no fim, então um retry ou um repair run refaz os mesmos meses sem duplicar. Eu provo isso num teste de aceite que força a falha, repara a execução e compara a Gold com um recálculo do zero.

Para confiar nos números, a Gold se reconcilia com uma fonte externa de mercado: cada diferença tem um motivo conhecido ou o job falha.

Uma alternativa que eu descartei foi fazer tudo em materialized views: é mais simples, mas eu não conseguiria provar que só o mês afetado é refeito, nem controlar a marca d'água."

## Perguntas que podem cair

1. **O que é o grão de um fato e por que ele vem primeiro?** É o que uma linha representa. Ele define a chave, as dimensões possíveis e o que pode ser somado. Errar o grão gera dupla contagem.
2. **Qual a diferença entre chave natural e chave substituta?** A natural vem do sistema de origem (`cliente_id`). A substituta é criada pelo warehouse e identifica a linha da dimensão: numa SCD 2, identifica a versão.
3. **Por que o fato aponta para a versão vigente no mês, e não para a atual?** Para o passado não mudar quando o cliente muda: fevereiro continua mostrando o segmento de fevereiro.
4. **O que é uma medida semiaditiva?** Uma medida que soma em algumas dimensões e não em outras. O saldo soma entre contratos, mas não entre meses.
5. **Como você garante que um repair run não duplica?** Tarefas idempotentes: MERGE por chave natural, só nos meses afetados, e a marca d'água só anda depois de tudo gravado. E um teste que força a falha e compara com um recálculo.
6. **O que `WHEN NOT MATCHED BY SOURCE` resolve?** Apaga do destino o que sumiu da origem. Com a condição do mês, apaga só dentro dos meses que estão sendo refeitos.
7. **O que é um contrato de dados?** A promessa versionada do produtor ao consumidor: schema, chave, regras de qualidade, dono e frequência. No projeto, o teste de qualidade é gerado a partir dele.
8. **Como funciona o PD × LGD × EAD?** EAD é a exposição (o saldo), PD a chance de default e LGD a perda se houver default. A perda esperada é o produto dos três. No projeto, os parâmetros são didáticos, por faixa de atraso.

## Para fixar (opcional)

1. Acrescente ao contrato `inadimplencia_over90` uma regra `qtd_over90_nao_passa_do_total` (`qtd_contratos_over90 <= qtd_contratos`) e rode `tests/data_quality`. Nenhuma linha de Python muda.
2. Em `plan_months`, o que aconteceria se um pagamento atrasado de janeiro chegasse em março, depois de fevereiro ter fechado? Escreva o teste unitário que prova que só janeiro é refeito.
3. Mude o PD da faixa `31-60` no CSV para `0.30`, rode só `gold_incremental` com `recalcular_tudo=true` e confira quanto muda a perda esperada do estágio 2.
