---
description: Bônus Operação do credit-lakehouse - observabilidade, data profiling, alertas, runbook completo, README final em inglês e roteiro de apresentação de 10 minutos.
disable-model-invocation: true
---

# Bônus Operação e entrega

**Pronto quando:** alguém de fora consegue rodar o projeto só com o README.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos: linhas "Bônus Operação" de `.claude/referencia/conceitos.md`.

## 1. Observabilidade

- Painel de operação (dashboard AI/BI separado) com: duração e status das execuções do job, linhas processadas por tabela, linhas em quarentena por regra, métricas de expectations.
- Fontes: event log do pipeline e histórico de execuções do job. Use as system tables (`system.lakeflow`, `system.billing`) só se o ADR 0002 mostrou que estão disponíveis; senão, registre o plano B.
- Custo: se `system.billing` estiver disponível, uso por execução; senão, explique no guia como seria.

## 2. Qualidade contínua

- Data profiling na `fct_carteira_mensal` (confira na doc a configuração atual e se funciona na Free Edition).
- Alertas SQL: quarentena acima de um limite, reconciliação com diferença sem motivo, job sem rodar há mais de um dia. Notificação para o e-mail configurado na etapa 3.

## 3. Runbook

Complete `docs/runbook.md` com uma entrada por cenário: job falhou, pipeline com expectation falhando, quarentena crescendo, reconciliação aberta, cota da Free Edition estourada, app parado após 24 h, deploy em prod falhou. Cada uma: sintoma → onde olhar → causa provável → correção → como confirmar.

## 4. README final (inglês)

- O que o projeto é e o problema de negócio, em 5 linhas.
- Diagrama de arquitetura (Mermaid).
- Stack e o porquê de cada escolha, com link para os ADRs.
- **Como rodar do zero**, passo a passo: pré-requisitos, conta Free Edition, login da CLI, fork, secrets do GitHub, primeiro deploy, carga inicial do gerador, onde ver o dashboard e o app.
- Como os testes provam cada etapa.
- Limitações honestas (Free Edition, provisão didática, dados fictícios).
- Links para os guias (em português) e para o roteiro de apresentação.

## 5. Teste de reprodução

Prove que o README basta:
1. crie um target `demo` com catálogos ou schemas próprios;
2. siga o README **literalmente**, num clone novo em pasta temporária, sem usar nada que não esteja escrito nele;
3. cada passo em que precisou de algo não documentado vira correção no README;
4. repita até rodar de ponta a ponta sem desvio; depois apague o target `demo` (com confirmação do Marcos).

Se o Marcos quiser, ele (ou um amigo) faz o teste final num workspace próprio. Registre quem fez e o resultado.

## 6. Apresentação de 10 minutos

`docs/apresentacao.md`: roteiro de 10 minutos para entrevista, com o problema, a arquitetura, 3 decisões difíceis (com a alternativa descartada), uma demonstração (dashboard, app, um teste de aceite) e o que faria diferente num ambiente corporativo. Inclua as 10 perguntas mais prováveis da banca, com a resposta curta.

## 7. Pronto quando

`docs/evidencias/bonus-operacao.md` com o registro do teste de reprodução (passos, desvios encontrados, correções), o painel de operação funcionando e os alertas disparando num teste controlado.

## 8. Guia

`docs/guia/bonus-operacao.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- o que observar num pipeline de dados e por quê;
- event log e system tables: o que cada um mostra;
- data profiling e detecção de anomalias;
- como um runbook reduz o tempo de recuperação;
- como apresentar o projeto (resumo do roteiro).
