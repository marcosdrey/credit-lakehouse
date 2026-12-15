---
description: Bônus IA do credit-lakehouse - ai_classify nas anotações de cobrança e agente RAG sobre a Resolução CMN 4.966 com Databricks AI Search, MLflow Tracing e avaliação com 30 perguntas.
disable-model-invocation: true
---

# Bônus IA aplicada

**Pronto quando:** o agente passa no conjunto de 30 perguntas de teste.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos: linhas "Bônus IA" de `.claude/referencia/conceitos.md`. Confira na doc o que a Free Edition oferece de AI Functions, modelos de base, Databricks AI Search (1 endpoint) e MLflow.

## 1. Passo do Marcos

A Free Edition não acessa a internet livremente. Peça ao Marcos para baixar o PDF oficial da **Resolução CMN nº 4.966** no site do Banco Central e enviá-lo ao Volume `/Volumes/<catálogo>/docs/regulatorio/` (mostre o comando `databricks fs cp`). Use só o texto oficial.

## 2. Classificação das anotações de cobrança

- Confira se o gerador produz anotações variadas e realistas em `eventos_cobranca` (promessa de pagamento, contestação, sem contato, renegociação, número errado...). Se não, melhore o gerador num PR próprio, mantendo o determinismo.
- Tabela Gold `cobranca_classificada` com `ai_classify` (e `ai_extract` para data prometida e valor, se fizer sentido), processando **só o incremental**, para não gastar cota.
- Avaliação: 50 anotações rotuladas pelo próprio gerador (ele sabe a intenção que gerou); meça a acurácia e registre.

## 3. Agente RAG sobre a Resolução 4.966

- Extraia o texto do PDF, divida em trechos por artigo/parágrafo (preserve o número do artigo como metadado) e grave numa tabela Delta.
- Índice no Databricks AI Search (1 endpoint na Free Edition) sincronizado com essa tabela.
- Agente que responde em português, **sempre citando o artigo** e dizendo quando a resposta não está na resolução. Confira na doc a forma atual de criar e servir o agente na Free Edition.
- MLflow Tracing ligado: cada pergunta gera um trace com a recuperação e a resposta.

## 4. Conjunto de avaliação (30 perguntas)

- 30 perguntas em `tests/ai/perguntas_4966.yaml`, cada uma com a resposta esperada e o artigo de referência, **tiradas do texto oficial**. Inclua 5 perguntas fora do escopo, em que a resposta certa é "não está na resolução".
- Peça ao Marcos para revisar o arquivo antes de usá-lo como critério (é a única revisão de conteúdo que ele faz nesta etapa).
- Avaliação com MLflow (juízes de corretude e de fidelidade ao contexto; confira os nomes atuais na doc). Critério de aprovação: pelo menos 26 de 30 corretas e nenhuma resposta inventada nas 5 fora do escopo. Registre o critério no ADR 0010.

## 5. Pronto quando

`tests/acceptance/test_bonus_ia.py` roda a avaliação e confere o critério do ADR 0010. Evidência em `docs/evidencias/bonus-ia.md`: placar, os erros e o que foi ajustado (tamanho do trecho, número de trechos recuperados, instruções).

Aviso no README: o agente é didático e não substitui leitura jurídica da norma.

## 6. Guia

`docs/guia/bonus-ia.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- o que são AI Functions e quando usar no lugar de um modelo treinado;
- RAG do zero: embeddings, divisão em trechos, busca, montagem do contexto e resposta, num diagrama Mermaid;
- por que citar o artigo e como o agente lida com perguntas fora do escopo;
- tracing e avaliação: o que um trace mostra e como os juízes funcionam;
- o que mudou entre a primeira avaliação e a final.
