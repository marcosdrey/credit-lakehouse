# 0008. Modelo dimensional da Gold (estrela Kimball) e divisão pipeline × PySpark

Status: aceito

Contexto: a Gold precisa responder perguntas de carteira (safra, inadimplência e provisão) com números que batem com as fontes externas (`scr_mercado_mensal` e `bureau_mensal`). Um pagamento que chega depois do fechamento do mês (regra 12) muda um mês que já estava fechado, e esse mês precisa ser refeito **sem sobrescrever a tabela inteira**. Tudo roda serverless na Free Edition, com um pipeline ativo por vez.

## Grão de cada fato

| Fato | Grão (uma linha por...) | Dimensões | Medidas |
|---|---|---|---|
| `fct_carteira_mensal` | contrato **por mês de referência fechado** em que o contrato tem saldo devedor > 0 no último dia do mês | `dim_cliente` (versão vigente no fim do mês), `dim_produto`, `dim_safra`, `dim_tempo` (último dia do mês) | `saldo_devedor`, `saldo_vencido`, `dias_atraso`, `qtd_parcelas_atraso`; atributos derivados `faixa_atraso` e `estagio_risco` |
| `fct_pagamentos` | pagamento válido (com contrato existente) | `dim_cliente` (versão vigente na data do pagamento), `dim_produto`, `dim_safra`, `dim_tempo` (data do pagamento) | `valor_pago`, `dias_atraso_pagamento` |

`contrato_id`, `pagamento_id` e `numero_parcela` ficam no fato como **dimensões degeneradas** (identificadores sem tabela própria).

## Chaves substitutas

| Dimensão | Chave substituta | Como nasce | Membro "desconhecido" |
|---|---|---|---|
| `dim_cliente` (SCD 2) | `sk_cliente BIGINT` | `xxhash64(cliente_id, valido_de)`: uma chave por **versão** do cliente | `-1` |
| `dim_produto` | `sk_produto INT` | código fixo no catálogo de produtos (`credit_lakehouse.gold.catalog`) | `-1` |
| `dim_safra` | `sk_safra INT` | `yyyymm` da safra (ex.: `202401`) | `-1` |
| `dim_tempo` | `sk_tempo INT` | `yyyymmdd` da data (ex.: `20240131`) | não precisa: o calendário cobre todo o período |

Por que hash e não coluna `IDENTITY` na `dim_cliente`: a dimensão é uma materialized view recalculada pelo motor, e uma coluna de identidade renumeraria as versões a cada recálculo. Com o hash, a mesma versão (cliente + início de vigência) sempre recebe a mesma chave, em qualquer ambiente e em qualquer recálculo. O início de uma versão nunca muda: uma mudança fora de ordem só altera o **fim** da versão anterior (testado na etapa 2).

## Ligação do fato com a versão vigente

O fato liga o contrato à versão da `dim_cliente` **vigente no fim do mês de referência**: `valido_de < fim_do_mês + 1 dia` e (`valido_ate` nulo ou `valido_ate >= fim_do_mês + 1 dia`). Uma mudança de renda em março não reescreve o segmento de janeiro.

## Divisão entre o pipeline e o PySpark

- **Lakeflow pipeline (materialized views)**: `dim_cliente`, `dim_produto`, `dim_tempo`, `dim_safra` e `fct_pagamentos`. São funções puras do estado atual da Silver, e o motor decide sozinho quando refazer cada uma (de forma incremental quando consegue). O histórico SCD 2 do AUTO CDC muda de nome para `silver.clientes_historico`. A `gold.dim_cliente` passa a ser a MV que acrescenta a chave substituta, os nomes de vigência (`valido_de`, `valido_ate`, `versao_atual`) e o membro desconhecido.
- **PySpark com MERGE (tarefa `gold_incremental`)**: `fct_carteira_mensal`, os três produtos, a `reconciliacao` e a `parametros_risco`. Aqui o controle fino importa: o conjunto de **meses afetados** é calculado a cada execução (meses recém-fechados mais os `mes_reprocessar` dos pagamentos que chegaram desde a última marca) e só esses meses são refeitos, com `MERGE ... WHEN NOT MATCHED BY SOURCE AND mes IN (afetados) THEN DELETE`. Uma MV não deixa escolher quais meses recalcular, nem guardar uma marca d'água própria.

Alternativas descartadas:
- **Tudo em MVs no pipeline**: mais simples, mas não dá para provar "reprocessa só o mês afetado", e as MVs da Gold dependeriam da ordem de recálculo dentro do pipeline.
- **Tudo em PySpark**: perderia a linhagem e o recálculo automático das dimensões, que são simples.
- **Segundo pipeline só para a Gold**: a Free Edition permite um pipeline ativo por tipo, o job ficaria mais longo e as dimensões precisariam existir antes do fato de carteira.

## Consequências

- Mais fácil: o reparo de uma execução é seguro. Cada tarefa reescreve os mesmos meses com MERGE, e a marca d'água só anda no fim (padrão da etapa 1).
- Mais fácil: a mesma regra de "aberto no fim do mês" serve para o fato, para o produto de safra e para a reconciliação.
- Mais difícil: a `dim_cliente` deixou de ser a tabela do AUTO CDC. No deploy de dev, a tabela antiga sai do pipeline e a MV entra no lugar (ver o guia da etapa 3). O histórico SCD 2 de dev recomeça na versão atual de cada cliente (o mesmo efeito de um full refresh, já descrito no runbook).
- Mais difícil: um mês fechado só muda quando chega um pagamento atrasado. Outra correção retroativa no core (que o gerador não produz) exigiria rodar a tarefa com `--recompute-all`.

Fontes:
- https://docs.databricks.com/aws/en/delta/merge (`WHEN NOT MATCHED BY SOURCE`, DBR 12.2+)
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes
- https://docs.databricks.com/aws/en/ldp/cdc
- Kimball, R.; Ross, M. *The Data Warehouse Toolkit*, 3ª ed. (grão, dimensões degeneradas, chaves substitutas, membro desconhecido)
