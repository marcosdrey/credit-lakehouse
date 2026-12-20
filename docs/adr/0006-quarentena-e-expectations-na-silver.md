# 0006. Quarentena na Silver: expectations de aviso num dataset privado + duas tabelas publicadas

Status: aceito

Contexto: a regra 12 do gerador injeta sujeira de propósito (CPF com máscara, data em dois formatos, linha duplicada, pagamento órfão, pagamento lançado depois do fechamento, coluna nova). A Silver precisa separar o que está bom do que não está, **guardar** o que foi rejeitado com o motivo (para alguém investigar) e **medir** quantas linhas cada regra reprovou. O "Pronto quando" da etapa 2 exige que as quarentenas tenham exatamente as linhas sujas esperadas para a seed.

## Opções

- **`expect_or_drop` na tabela limpa**: simples, e o event log conta as linhas descartadas. Mas a linha some: não há onde investigar.
- **Duas tabelas com a regra invertida** (`expect_or_drop(regra)` na limpa e `expect_or_drop(NOT regra)` na quarentena): guarda tudo, mas cada regra é escrita duas vezes, e as métricas aparecem em dobro (cada linha reprova numa das duas tabelas).
- **Padrão da doc ("quarantine invalid records")**: um dataset com `expect_all` (aviso, que mantém a linha e registra a métrica) e uma coluna `is_quarantined = NOT(regra1 AND regra2 ...)`. Duas views leem esse dataset: uma com as válidas e outra com as inválidas.
- **Padrão da doc, mas com tabelas publicadas no lugar das views** (escolhida).

## Decisão

Para cada fonte que tem regra de descarte (`clientes`, `pagamentos`, `bureau_mensal`, `scr_mercado_mensal`):

1. Um dataset **privado** (`private=True`, não aparece no catálogo), por exemplo `clientes_validados`, com as regras como **expectations de aviso** (`@dp.expect_all`). Cada regra vira uma métrica `passed_records`/`failed_records` no event log.
2. A coluna `motivo_quarentena` traz os nomes das regras quebradas, separados por vírgula (`transforms.quarantine_reason`), e é nula quando a linha passa em todas. Uma regra que dá nulo conta como quebrada, igual a uma expectation.
3. Duas tabelas **publicadas** leem o dataset privado: a limpa (`motivo_quarentena IS NULL`) e `<nome>_quarentena` (o resto, com o motivo).

As regras ficam num único dicionário por fonte (nome → expressão SQL), usado tanto pela expectation quanto pelo motivo. Assim não há regra escrita duas vezes.

| Fonte | Regra | Tratamento |
|---|---|---|
| `clientes` | `documento_valido`: CPF (PF) ou CNPJ (PJ) com os dígitos verificadores certos, calculados com funções nativas do Spark | Máscara removida antes; o inválido vai para `clientes_quarentena` |
| `pagamentos` | `contrato_existe`: o contrato está na Bronze | O órfão vai para `pagamentos_quarentena`; o alerta é a métrica do event log (o e-mail de falha entra na etapa 3) |
| `bureau_mensal` | `data_referencia_valida`: a data converte em `yyyy-MM-dd` ou `dd/MM/yyyy` | O que não converte vai para `bureau_mensal_quarentena` |
| `scr_mercado_mensal` | `sem_dados_resgatados`: `_rescued_data` nulo | O que o Auto Loader não conseguiu encaixar vai para `scr_mercado_mensal_quarentena` |

O que **não** é quarentena:
- **Duplicatas** dos arquivos mensais: são removidas pela chave natural (cliente + mês), com `row_number` numa janela. Não há o que investigar, porque as linhas são cópias.
- **Pagamento lançado depois do fechamento**: o pagamento é válido. Ele fica marcado (`chegou_apos_fechamento`, `mes_reprocessar`) para a Gold refazer o mês com MERGE na etapa 3.

Por que tabelas e não views: a quarentena precisa ser consultável de fora do pipeline (testes de aceite, investigação, alertas da etapa 3), com comentários no Unity Catalog. Uma view temporária só existe dentro do pipeline.

## Consequências

- Mais fácil: uma linha nunca some sem rastro. As métricas por regra saem do event log (`details:flow_progress.data_quality.expectations`), e a contagem da quarentena deve bater com elas. O teste de aceite confere as duas coisas.
- Mais difícil: um dataset a mais por fonte (o privado), que ocupa armazenamento. O volume da Free Edition é pequeno, então isso não pesa.
- `expect_or_fail` não foi usado: nenhuma das sujeiras deve parar o pipeline. Ele fica reservado para invariantes (por exemplo, a chave não nula nas tabelas do AUTO CDC, que hoje é aviso e pode virar falha se algum dia aparecer).

## Fontes

- https://docs.databricks.com/aws/en/ldp/expectations
- https://docs.databricks.com/aws/en/ldp/expectation-patterns (seção "quarantine invalid records")
- https://docs.databricks.com/aws/en/ldp/monitor-event-logs
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-streaming-table (`expect_all` como parâmetro de `create_streaming_table`)
