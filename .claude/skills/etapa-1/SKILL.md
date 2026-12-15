---
description: Etapa 1 do credit-lakehouse (Ingestão) - gerador com as regras 7 a 12, arquivos mensais no Volume, extração incremental do Lakebase e Auto Loader na Bronze.
disable-model-invocation: true
---

# Etapa 1 — Ingestão

**Pronto quando:** rodar a ingestão duas vezes seguidas não duplica nenhuma linha.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 1" de `.claude/referencia/conceitos.md`.

## 1. Gerador: regras 7 a 12

Leia `.claude/referencia/dominio.md` e complete o gerador:

- 7 (pagamento e atraso por faixas, com chance de atraso por score e produto; consignado quase nunca atrasa), 8 (renegociação ligada ao contrato original), 9 (estágio de risco), 10 (mudança cadastral de cerca de 2% dos clientes por mês), 11 (sazonalidade) e 12 (sujeira proposital, todos os tipos da tabela);
- no fechamento de cada mês simulado, os arquivos `bureau_mensal` e `scr_mercado_mensal` em CSV no Volume de landing (`/Volumes/<catálogo>/landing/...`), com o mês no nome do arquivo;
- em algum mês fixo, o `scr_mercado_mensal` ganha uma coluna nova (sujeira da regra 12);
- a sujeira é **determinística**: a mesma seed suja sempre as mesmas linhas, para os testes saberem o que esperar.

Testes unitários para cada regra nova (por exemplo: o estágio sai da faixa certa; a renegociação aponta para o contrato original; a proporção de mudanças cadastrais fica perto de 2% para uma seed conhecida).

## 2. Bronze do Lakebase: extração incremental

- Leia as tabelas do Lakebase pelo catálogo registrado no Unity Catalog na etapa 0.
- Para cada tabela, guarde a marca d'água (maior `updated_at` já lido) numa tabela de controle (`bronze._controle_extracao`).
- Cada execução lê só `updated_at > marca d'água`, grava na Bronze com **MERGE** pela chave primária e só então avança a marca d'água. Se cair no meio, a próxima execução repete o intervalo sem duplicar.
- Colunas técnicas na Bronze: `_ingestao_em`, `_origem`.
- Cuidado com fuso horário e com registros que têm o mesmo `updated_at` da marca d'água (use `>=` com MERGE, ou explique a escolha no ADR).
- **ADR 0005**: por que extração por `updated_at` + MERGE (e não CDF do Lakebase nem Lakeflow Connect, indisponíveis na Free Edition).

## 3. Bronze dos arquivos: Auto Loader

- Auto Loader (`cloudFiles`) lendo CSV do Volume, com `schemaLocation`, checkpoint próprio, schema hints para as colunas conhecidas e evolução de schema que **acrescenta a coluna nova** (confira na doc o modo atual e o comportamento da coluna `_rescued_data`).
- Trigger `availableNow` (o serverless não roda streaming contínuo; confira na doc).
- Coluna `_arquivo_origem` com o caminho do arquivo (metadados do arquivo; confira o nome atual da coluna na doc).
- Não trate a sujeira aqui. A Bronze guarda tudo como chegou; a Silver limpa.

## 4. Job

Atualize o job no bundle: `gerador` → (`extrair_lakebase` e `ingerir_arquivos` em paralelo). Retries simples em cada tarefa.

## 5. Pronto quando

`tests/acceptance/test_etapa_1.py`, em dev:
1. roda o gerador para alguns dias, incluindo um fechamento de mês;
2. roda a ingestão e guarda as contagens de cada tabela Bronze;
3. roda a ingestão de novo, sem gerar nada novo: as contagens precisam ser **iguais**, e não pode haver chave primária duplicada;
4. gera mais um dia e roda: só as linhas novas ou alteradas entram;
5. simula queda no meio (por exemplo, interrompendo depois do MERGE e antes de avançar a marca d'água) e confirma que a reexecução não duplica;
6. confere que a coluna nova do `scr_mercado_mensal` apareceu na Bronze.

Evidência em `docs/evidencias/etapa-1.md`.

## 6. Guia

`docs/guia/etapa-1.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- idempotência explicada com um exemplo concreto do que dá errado sem ela;
- marca d'água e MERGE, com o trecho real e linha a linha;
- Auto Loader: o que o checkpoint e o `schemaLocation` guardam, e por que rodar duas vezes não relê arquivos;
- `availableNow` versus streaming contínuo;
- evolução de schema e `_rescued_data`, com o exemplo da coluna nova;
- as regras 7 a 12 do gerador e a sujeira proposital (o que vai ser tratado na Silver).
