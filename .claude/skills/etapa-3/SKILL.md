---
description: Etapa 3 do credit-lakehouse (Gold e orquestração) - estrela Kimball, 3 produtos de dados com contrato, reconciliação entre fontes, job único com retries e alertas, testes de integração e de qualidade.
disable-model-invocation: true
---

# Etapa 3 — Gold e orquestração

**Pronto quando:** a reconciliação entre fontes fecha em 100% (ou cada diferença é explicada por uma regra conhecida), e reparar uma execução do job não duplica dados.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 3" de `.claude/referencia/conceitos.md`. A Azure **não** entra aqui: ela é o bônus Azure.

**Passo do Marcos:** o e-mail que recebe os alertas de falha do job. Peça no começo e guarde como variável do bundle (não fixe no código).

## 1. Modelo em estrela

Leia a seção "Modelo de dados" de `.claude/referencia/dominio.md`.

- **Antes de codar**, escreva o **ADR 0007 — Modelo dimensional**: o grão de cada fato em uma frase (por exemplo, "uma linha por contrato por mês de referência"), as dimensões de cada fato e as chaves substitutas.
- Dimensões: `dim_cliente` (SCD2 da etapa 2, com chave substituta), `dim_produto`, `dim_tempo`, `dim_safra`.
- Fatos: `fct_carteira_mensal` (saldo, dias de atraso, estágio de risco por contrato e mês) e `fct_pagamentos`.
- O fato liga o cliente à versão da `dim_cliente` **vigente no mês de referência** (join por período de vigência).
- Atualização incremental: o pagamento que chega depois do fechamento reprocessa **só o mês afetado**, com MERGE. Nada de sobrescrever a tabela inteira.
- Use o pipeline (materialized views) onde ele resolve bem, e PySpark puro com MERGE onde precisar de controle fino. Registre a divisão no ADR.

## 2. Produtos de dados e contratos

- `carteira_por_safra`, `inadimplencia_over90` e `provisao_perda_esperada`, conforme o domínio.
- PD e LGD como **tabela de parâmetros** por faixa de atraso (didática), não fixados no código.
- Um contrato YAML por produto em `contracts/`: dono, descrição, schema (colunas, tipos, chave), regras de qualidade da tabela do domínio, frequência de atualização.
- `tests/data_quality/` lê os contratos e verifica as tabelas publicadas (o teste é genérico; as regras vêm do YAML).

## 3. Reconciliação entre fontes

- Tabela `gold.reconciliacao`: por cliente e mês, saldo calculado a partir do core × saldo do `scr_mercado_mensal`, a diferença e o **motivo** quando houver (por exemplo, "pagamento atrasado ainda não reprocessado").
- Toda diferença sem motivo conhecido é falha.

## 4. Job único

Um só Lakeflow Job no bundle, nesta ordem:
`gerador` → (`extrair_lakebase`, `ingerir_arquivos`) → `pipeline` → `gold_incremental` (se houver parte em PySpark) → `testes_qualidade`.

- Retries com intervalo, timeout por tarefa e notificação de falha por e-mail (variável do bundle).
- Parâmetros do job (data de referência, seed) passados às tarefas.
- Agendamento diário **pausado em dev** (para não gastar cota) e ativo só em prod; confira na doc como o modo de desenvolvimento trata agendamentos.
- Remova os jobs avulsos das etapas anteriores, se ainda existirem.

## 5. Testes de integração no CI

- `tests/integration/`: o pipeline completo num **schema descartável** criado e apagado pelo próprio teste, com uma seed pequena.
- Acrescente ao `ci.yml`. Cuidado com a cota: volume mínimo e um só caso de ponta a ponta.

## 6. Pronto quando

`tests/acceptance/test_etapa_3.py`, em dev:
1. roda o job inteiro;
2. confere `gold.reconciliacao`: 100% fechada ou com motivo em toda diferença;
3. força a falha de uma tarefa intermediária (por exemplo, um parâmetro que faça a tarefa `gold_incremental` falhar), corrige e faz o **reparo** da execução (repair run);
4. confere que as contagens e somas da Gold são as mesmas de uma execução sem falha;
5. roda os testes de qualidade dos contratos: todos passam.

Evidência em `docs/evidencias/etapa-3.md`, incluindo o print textual do grafo do job (`databricks jobs get`).

## 7. Runbook

Comece o `docs/runbook.md` com a entrada "O job falhou: o que eu faço" (onde olhar, como reparar, como confirmar que não duplicou).

## 8. Guia

`docs/guia/etapa-3.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- Kimball: grão, fato, dimensão e chave substituta, com o diagrama Mermaid da estrela;
- por que o fato liga à versão da dimensão vigente no mês, com exemplo;
- o que é um produto de dados e um contrato de dados, com o YAML real;
- a reconciliação como prova de confiança nos números;
- o grafo do job, retries, timeout e o reparo de execução;
- o cálculo didático de PD × LGD × EAD, com um exemplo numérico e o aviso de que não é um modelo real.
