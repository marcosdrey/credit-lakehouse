---
description: Etapa 2 do credit-lakehouse (Silver) - Lakeflow pipeline com expectations, quarentena, tratamento da sujeira proposital e SCD tipo 2 com AUTO CDC na dim_cliente.
disable-model-invocation: true
---

# Etapa 2 — Silver

**Pronto quando:** uma mudança de renda no Lakebase vira uma nova versão na `dim_cliente`.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 2" de `.claude/referencia/conceitos.md`.

## 1. Conferir a API atual

Antes de escrever o pipeline, confirme na doc de Lakeflow pipelines (`docs.databricks.com/.../ldp/`):
- o módulo Python atual e os decoradores de tabela, streaming table e materialized view;
- a sintaxe de expectations (avisar, descartar, falhar);
- a assinatura atual de `create_auto_cdc_flow` (chaves, `sequence_by`, `stored_as_scd_type`, colunas ignoradas);
- como o pipeline publica em mais de um schema (Silver e, depois, Gold);
- como declarar o pipeline no bundle (serverless, catálogo, schema, modo de desenvolvimento em dev).

Registre as URLs no guia.

## 2. Pipeline Silver

Em `src/credit_lakehouse/silver/`, lendo a Bronze:

- **clientes**: CPF padronizado (só dígitos) e com dígito verificador validado **com funções nativas do Spark**, sem UDF Python (se for inviável, explique no ADR); CPF inválido vai para quarentena.
- **bureau_mensal**: data convertida com os dois formatos (`coalesce` de duas tentativas de conversão); o que falhar nos dois vai para quarentena.
- **arquivos mensais**: duplicatas removidas pela chave natural (cliente + mês).
- **pagamentos**: pagamento sem contrato vai para quarentena e gera alerta (expectation com métrica); pagamento que chega depois do fechamento do mês fica marcado para o reprocessamento do mês afetado na Gold (etapa 3).
- **scr_mercado_mensal**: a coluna nova chega tipada; o que estiver em `_rescued_data` é tratado ou vai para quarentena.

Padrão de quarentena: para cada tabela com regra de descarte, uma tabela `<nome>_quarentena` com as linhas reprovadas e o motivo. Confira na doc o padrão recomendado (duas tabelas com a regra invertida, ou outra forma atual) e registre no ADR 0006.

Comentários em toda tabela e coluna da Silver (descoberta e linhagem no Unity Catalog).

## 3. SCD tipo 2: `dim_cliente`

- `create_auto_cdc_flow` a partir do fluxo de mudanças de `clientes`, com chave `cliente_id`, `sequence_by` em `updated_at` e `stored_as_scd_type = 2`.
- Acompanhe só as colunas que importam para a história (renda, segmento, agência); mudanças em colunas técnicas não abrem versão nova.
- Mudanças fora de ordem: o `sequence_by` precisa resolver. Faça um teste que mande uma mudança atrasada.

## 4. Testes

- Unitários das funções de limpeza (CPF, datas, deduplicação), em PySpark com Databricks Connect serverless.
- Teste do pipeline com dados conhecidos, seguindo a doc de testes de pipelines: entrada fixa → saída esperada no SCD2 (versões, datas de início e fim, versão vigente).
- Expectations: confira, pelo event log do pipeline, que as métricas de linhas descartadas batem com a sujeira que o gerador injetou para a seed de teste.

## 5. Job

Acrescente ao job a tarefa do pipeline, depois da ingestão. Lembre do limite de 1 pipeline ativo por tipo na Free Edition.

## 6. Pronto quando

`tests/acceptance/test_etapa_2.py`, em dev:
1. escolhe um cliente e guarda a versão vigente na `dim_cliente`;
2. altera a renda dele direto no Lakebase de dev (atualizando o `updated_at`);
3. roda ingestão + pipeline;
4. confere que a versão antiga foi fechada (data de fim preenchida) e que existe uma nova versão vigente com a renda nova;
5. roda de novo sem mudanças e confere que nenhuma versão nova apareceu;
6. confere que as quarentenas têm exatamente as linhas sujas esperadas para a seed.

Evidência em `docs/evidencias/etapa-2.md`.

## 7. Guia

`docs/guia/etapa-2.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- streaming table versus materialized view, com quando usar cada uma;
- expectations: os três comportamentos e o padrão de quarentena adotado;
- SCD tipo 1 versus tipo 2, com uma tabela de exemplo antes e depois da mudança de renda;
- AUTO CDC linha a linha, incluindo `sequence_by` e o caso fora de ordem;
- validação de CPF com funções nativas, explicada passo a passo;
- como ler o event log para ver as métricas de qualidade.
