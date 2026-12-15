---
description: Descobre qual é a próxima etapa do credit-lakehouse e a constrói de ponta a ponta, seguindo o protocolo do CLAUDE.md.
argument-hint: "[etapa opcional: 0-5, azure, ia, operacao]"
disable-model-invocation: true
---

Construa a próxima etapa do credit-lakehouse. Etapa pedida pelo Marcos (opcional): $ARGUMENTS

1. **Descubra a etapa.**
   - Se `$ARGUMENTS` trouxer uma etapa, use essa. Se ela depender de uma etapa anterior ainda aberta, avise e pergunte se ele quer mesmo pular.
   - Senão, leia `docs/status.md`. Se não existir, o repositório está vazio: a etapa é a 0.
   - Siga a ordem: 0 → 1 → 2 → 3 → 4 → 5. Depois da 5, pergunte qual bônus fazer (Azure, IA ou Operação).
   - Se a última etapa ficou "em andamento", continue de onde parou ("Onde paramos" no `docs/status.md`).

2. **Carregue as instruções da etapa.** Leia o arquivo da skill correspondente e siga-o como se o Marcos tivesse digitado o comando:
   - etapa 0 a 5 → `.claude/skills/etapa-N/SKILL.md`
   - Azure → `.claude/skills/bonus-azure/SKILL.md`
   - IA → `.claude/skills/bonus-ia/SKILL.md`
   - Operação → `.claude/skills/bonus-operacao/SKILL.md`

3. **Antes de começar a construir**, mande ao Marcos uma mensagem curta com:
   - qual etapa vai construir e o "Pronto quando" dela;
   - os passos que só ele pode fazer nesta etapa, com os comandos exatos, para ele adiantar enquanto você trabalha.
   Não espere a resposta para começar o que não depende dele.

4. Construa seguindo o protocolo da seção 2 do CLAUDE.md, até o passo 10 (parar e reportar). Uma etapa por sessão.
