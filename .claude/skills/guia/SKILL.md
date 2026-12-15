---
description: Escreve ou reescreve o guia de estudo de uma etapa (docs/guia/etapa-N.md), explicando o que foi construído, por quê e como, para o Marcos aprender e explicar numa entrevista.
argument-hint: "[etapa: 0-5, azure, ia, operacao] [pedido opcional, ex.: 'explica melhor o AUTO CDC']"
disable-model-invocation: true
---

Escreva o guia da etapa indicada em: $ARGUMENTS

1. Leia a seção 7 do CLAUDE.md (regras de escrita e estrutura do guia). Siga-a à risca.
2. Leia o código real da etapa no repositório (os PRs dela: `gh pr list --state merged --search "etapa-N"`), os ADRs, `docs/evidencias/etapa-N.md` e as linhas da etapa em `.claude/referencia/conceitos.md`.
3. Para cada conceito, abra a página oficial e confirme o que vai afirmar. Cite a URL. O que não confirmar, diga que não confirmou.
4. Use trechos **reais** do repositório (com o caminho do arquivo), explicados linha a linha quando não forem óbvios. Exemplos extras em PySpark direto, sem pandas.
5. Se o Marcos pediu algo específico (por exemplo, "explica melhor o AUTO CDC"), aprofunde essa parte sem encurtar o resto.
6. Se o guia já existe, atualize-o em vez de começar do zero, preservando o que estiver correto.
7. Abra um PR `docs: guia da etapa N`, espere o CI e faça o merge. Responda ao Marcos com o link do arquivo no GitHub e 3 linhas sobre o que o guia cobre.
