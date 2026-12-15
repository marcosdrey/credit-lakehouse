---
description: Etapa 4 do credit-lakehouse (Otimização e governança) - liquid clustering, análise de desempenho com query profile, permissões, máscaras de coluna, filtros de linha e tags de PII.
disable-model-invocation: true
---

# Etapa 4 — Otimização e governança

**Pronto quando:** a consulta mais lenta melhora, com evidência no query profile, e a máscara de CPF funciona por grupo.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 4" de `.claude/referencia/conceitos.md`. Releia o ADR 0002: ele diz o que a Free Edition permite em grupos, máscaras, filtros e ABAC.

## 1. Desempenho

1. **Linha de base.** Escreva 4 ou 5 consultas típicas de consumo sobre a Gold (carteira por safra e mês, inadimplência por produto e segmento, histórico de um cliente, provisão por estágio). Rode cada uma no SQL warehouse de dev com cache desligado (confira na doc como) e guarde tempo, bytes lidos, arquivos podados e o resumo do query profile.
2. Aumente o volume do gerador o suficiente para as diferenças aparecerem, **sem** estourar a cota (comece pequeno e suba aos poucos; registre o volume usado).
3. **Diagnóstico** da consulta mais lenta: leia o query profile (onde está o tempo, shuffle, spill, arquivos lidos versus podados). Se houver skew (por exemplo, poucos clientes PJ com muitos contratos), mostre-o.
4. **Mudanças**, uma de cada vez, medindo depois de cada uma:
   - liquid clustering nas tabelas certas (por exemplo, `fct_carteira_mensal` por mês e produto), com `OPTIMIZE`;
   - predictive optimization, se disponível (confira);
   - range join ou broadcast onde o plano mostrar ganho;
   - deletion vectors nas tabelas da Silver com muitas atualizações (confira se já vêm ligados).
5. **ADR 0008**: o que foi mudado, o antes e o depois, e o que foi testado sem ganho.

Evidência: `docs/evidencias/etapa-4.md` com a tabela antes × depois e trechos do query profile em texto.

## 2. Governança

- **Grupos e permissões**: grupos `analistas` (lê só a Gold) e `engenharia` (lê e escreve tudo em dev). Se a Free Edition não permitir grupos, use o plano B da seção 6 e registre.
- `GRANT` mínimo por camada, declarado como código (no bundle, se a doc permitir, ou num script SQL idempotente executado por uma tarefa do job).
- **Tags de PII** em CPF e renda.
- **Máscara de coluna** em CPF e renda: quem não está no grupo autorizado vê o valor mascarado.
- **Filtro de linha** por agência, com uma tabela de mapeamento usuário/grupo → agência.
- **ABAC** com governed tags, se disponível: uma política que aplica a máscara a toda coluna com a tag de PII. Se não estiver disponível, registre e mantenha as máscaras diretas.
- `VACUUM` com retenção explícita e documentada.

## 3. Pronto quando

`tests/acceptance/test_etapa_4.py`:
1. relê a evidência de desempenho e confere que a consulta mais lenta ficou mais rápida (tempo e arquivos lidos);
2. consulta a `dim_cliente` como um usuário **fora** do grupo autorizado (o service principal de teste, por exemplo) e confere que o CPF vem mascarado;
3. consulta como membro do grupo autorizado e confere que vem aberto;
4. confere que o filtro de linha devolve só as agências do mapeamento.

## 4. Guia

`docs/guia/etapa-4.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- como ler um query profile, usando o perfil real da consulta lenta;
- liquid clustering versus partição e ZORDER, e por que o clustering foi escolhido;
- shuffle, spill, skew e AQE, explicados com o caso do projeto;
- modelo de permissões do Unity Catalog (hierarquia e herança), com o diagrama Mermaid;
- máscara de coluna, filtro de linha e ABAC, com as funções reais explicadas linha a linha;
- o que a Free Edition não permitiu e como isso funcionaria num ambiente corporativo.
