---
description: Etapa 5 do credit-lakehouse (Semântica e consumo) - metric views, dashboard AI/BI com Genie, synced table no Lakebase e app no Databricks Apps.
disable-model-invocation: true
---

# Etapa 5 — Semântica e consumo

**Pronto quando:** dashboard, app e Gold mostram os mesmos números.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 5" de `.claude/referencia/conceitos.md`. Releia o ADR 0002 para saber o que a Free Edition permite (metric views, Genie, synced tables, Apps com Lakebase). Para o que não funcionar, aplique o plano B da seção 6.

## 1. Metric views

- Em `semantic/`, metric views em YAML sobre a Gold: saldo da carteira, percentual over 90, provisão estimada, quantidade de contratos, com as dimensões de tempo, safra, produto e segmento.
- Cada medida é definida **uma vez** aqui; dashboard, Genie e app usam estas definições.
- Confira na doc a sintaxe atual e como publicar pelo bundle ou por uma tarefa SQL idempotente.

## 2. Dashboard AI/BI

- Um dashboard "Carteira de crédito" sobre as metric views: evolução do saldo, curva de safra, over 90 por produto e segmento, provisão por estágio.
- Declarado como código no bundle (arquivo do dashboard em `resources/`; confira o formato atual na doc).
- Filtros de mês, produto e segmento.

## 3. Genie Agent

- Um Genie Agent sobre as metric views, com instruções em português explicando o domínio (safra, over 90, estágio, provisão didática) e 5 perguntas de exemplo.
- Se puder ser declarado como código, declare; senão, documente a configuração em `docs/` e registre o passo manual no `docs/status.md`.
- Teste com 5 perguntas e guarde as respostas na evidência.

## 4. Synced table e app

- Synced table de uma tabela de consumo da Gold (por exemplo, `cliente_resumo`: posição atual de cada cliente, contratos, atraso, estágio) para o Lakebase. Confira na doc o modo de sincronização e a chave primária exigida.
- Acrescente a sincronização ao fim do job.
- App em `app/` (Databricks Apps), declarado no bundle: busca de cliente por ID, com a posição atual dele e os indicadores gerais da carteira, lendo a synced table no Lakebase. Autenticação do app no Lakebase como manda a doc, sem segredo no código. Respeite a máscara de CPF.
- Lembre o limite da Free Edition: o app para 24 h depois de iniciado.

## 5. Pronto quando

`tests/acceptance/test_etapa_5.py`, em dev:
1. para um mês de referência, calcula saldo total, percentual over 90 e provisão total direto nas tabelas Gold;
2. calcula os mesmos números pelas metric views (a mesma fonte do dashboard);
3. lê os mesmos números na synced table do Lakebase (a mesma fonte do app);
4. os três precisam bater (tolerância zero para contagens; arredondamento documentado para valores);
5. confere que o app responde (endpoint de saúde ou uma consulta pela URL do app).

Evidência em `docs/evidencias/etapa-5.md`, com as três tabelas de números lado a lado e uma captura em texto das respostas do Genie.

## 6. Fechamento do essencial

Esta é a última etapa do essencial. Além do guia:
- atualize o README em inglês com o diagrama completo, como rodar e o link para cada guia;
- crie a tag `v1.0.0` (o release vai pedir a aprovação do Marcos no environment `prod`);
- avise o Marcos que o essencial terminou e liste os três bônus.

## 7. Guia

`docs/guia/etapa-5.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- o que é uma camada semântica e por que definir a medida uma vez só;
- a metric view real explicada linha a linha;
- como o Genie usa as metric views e as instruções;
- reverse ETL: por que servir o app pelo Lakebase e não direto da Gold;
- o diagrama Mermaid do caminho Gold → metric view → dashboard e Gold → synced table → app;
- como o teste de aceite prova que os números batem.
