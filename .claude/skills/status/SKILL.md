---
description: Mostra em que ponto o credit-lakehouse está - etapas, PRs, pendências do Marcos e o que ainda não foi confirmado.
disable-model-invocation: true
---

Mostre o status do credit-lakehouse ao Marcos.

1. Leia `docs/status.md` (se não existir, diga que nenhuma etapa começou e que o próximo passo é `/construir`).
2. Confira se o arquivo está em dia com a realidade: `git log --oneline -10`, `gh pr list`, `gh run list --limit 5`. Se houver diferença, corrija o `docs/status.md` num commit `docs: update status`, por PR.
3. Responda em no máximo 15 linhas:
   - uma tabela curta das etapas com o status de cada uma;
   - "Onde paramos", em uma frase;
   - as pendências do Marcos, com o comando exato de cada uma;
   - os itens "não confirmados" que ainda importam;
   - o próximo comando a rodar (normalmente `/construir`).
Sem datas e sem estimativas de prazo.
