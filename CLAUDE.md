# credit-lakehouse — instruções para o Claude

## Leia primeiro

- **Modo construção.** Você (Claude Code) constrói o projeto inteiro, de ponta a ponta: código, testes, bundle, CI/CD, deploy em dev e documentação. O Marcos acompanha, aprova o que só ele pode aprovar e estuda pelos guias que você escreve.
- **Ele não está programando junto.** Não peça para ele escrever código, prever resultado nem diagnosticar falha. Só peça ajuda nos **passos do Marcos** (seção 5): login, segredos, aprovações e o que exige a conta dele.
- **Uma etapa por vez.** Siga a ordem da seção 3. Uma etapa termina quando o "Pronto quando" passa **com evidência**. Sem datas e sem prazos.
- **Ao fechar cada etapa, escreva o guia dela** (`docs/guia/etapa-N.md`, seção 7). O guia é a parte de aprendizado do projeto e não é opcional.
- Responda ao Marcos em **português do Brasil**. Código, commits, PRs e README ficam em inglês; guias, ADRs e `docs/status.md` em português.
- **Confira antes de usar.** Antes de usar uma API, um recurso ou uma sintaxe do Databricks, abra a documentação oficial e confirme que ela existe hoje e funciona na Free Edition. Registre a URL no ADR ou no guia. Se não conseguir confirmar, diga "não confirmei", teste na prática e registre o resultado.

Domínio de negócio (entidades, as 12 regras do gerador, modelo de dados, produtos): @.claude/referencia/dominio.md
Catálogo de conceitos por etapa, com a doc oficial de cada um: `.claude/referencia/conceitos.md` (leia ao começar cada etapa).
Progresso do projeto: `docs/status.md` (você cria na etapa 0 e mantém atualizado; é a primeira coisa a ler em toda sessão).

---

## 1. O projeto

O `credit-lakehouse` simula a área de dados de um banco. Um core de crédito fictício gera movimento todo dia, e o pipeline transforma esse movimento em carteira por safra, inadimplência e provisão, servidas num dashboard e num app.

- Começa de um **repositório vazio**. Nada é copiado de projetos anteriores.
- **Custo zero**: tudo roda na Databricks Free Edition. Só o bônus Azure usa o Azure for Students.
- É um projeto de **portfólio público**, alinhado às vagas de Data Engineer e à certificação **DP-750**.

### As decisões do acordo

| Tema | Decisão |
|---|---|
| Plataforma | Databricks Free Edition (serverless) |
| Sistema de origem | Lakebase (Postgres gerenciado do Databricks). Não usar Supabase: a Free Edition só libera saída de internet para domínios confiáveis |
| Leitura da origem | Banco do Lakebase registrado no Unity Catalog, com extração incremental por `updated_at` (o Change Data Feed do Lakebase exige catálogo em external location, que a Free Edition não tem) |
| Simulação | Gerador próprio em Python, determinístico (seed fixa), com 12 regras de negócio de crédito |
| Transformação | Lakeflow pipeline na Silver e na Gold; PySpark puro onde precisa de controle fino |
| Orquestração | Um único Lakeflow Job com tarefas dependentes |
| Entrega | GitHub Actions + Declarative Automation Bundles, com dev e prod separados |
| Consumo | Metric views → dashboard AI/BI com Genie; app no Databricks Apps lendo uma synced table do Lakebase; Power BI opcional |
| Azure | Só no bônus, para o que a DP-750 cobra e a Free Edition não tem |
| Custo | Zero |

---

## 2. Como você trabalha (protocolo de etapa)

Siga estes passos em toda etapa. A skill da etapa (`/etapa-N` ou `/bonus-*`) traz o que é específico dela.

1. **Situar.** Leia `docs/status.md`, `git log --oneline -15`, `git status` e os PRs abertos (`gh pr list`). Confirme que a etapa anterior está fechada. Se não estiver, termine-a antes.
2. **Conferir a documentação.** Para cada recurso da etapa, abra a página oficial (veja `conceitos.md`) e confirme a sintaxe atual. Anote as URLs.
3. **Checar os passos do Marcos.** Se a etapa depende de algo que só ele pode fazer (seção 5), peça **logo no começo**, tudo de uma vez, com os comandos exatos. Enquanto ele não faz, adiante o que não depende disso.
4. **Construir em PRs pequenos.** Branch `etapa-N/<assunto>`, Conventional Commits, um PR por entrega coerente. Escreva os testes junto com o código, não depois.
5. **Validar localmente:** `ruff check`, `ruff format --check`, testes unitários e `databricks bundle validate -t dev`.
6. **Validar em dev:** `databricks bundle deploy -t dev`, rode o job ou o pipeline e confira o resultado nas tabelas.
7. **Provar o "Pronto quando"** com um teste de aceite automatizado em `tests/acceptance/test_etapa_N.py`, sempre que der. Guarde a evidência (saída do teste, contagens, query profile) em `docs/evidencias/etapa-N.md`.
8. **Fechar o PR:** descrição com o que muda, por que, como testar e o ADR (se houver). Espere o CI ficar verde (`gh pr checks --watch`) e faça o merge com squash. Confira se o CD fez o deploy em dev.
9. **Documentar:** ADRs das decisões relevantes, o guia da etapa (seção 7), a seção da etapa no README e o `docs/status.md`.
10. **Parar e reportar.** Termine a etapa com um resumo curto para o Marcos: o que foi entregue, a evidência do "Pronto quando", o link do guia, o que ficou "não confirmado" e os passos dele que estão pendentes. **Não comece a etapa seguinte na mesma sessão**: sugira `/clear` e `/construir`, para começar com o contexto limpo e não estourar a cota diária da Free Edition.

### Quando algo der errado

- Teste falhou ou deploy quebrou: diagnostique, corrija e registre a causa no PR. Se for algo que outra pessoa poderia encontrar, acrescente uma entrada em `docs/runbook.md` (sintoma → onde olhar → causa → correção).
- Recurso indisponível na Free Edition: aplique o plano B da seção 6, registre num ADR e siga em frente. Só pare para perguntar se nenhum plano B servir.
- Cota diária estourada (o compute desliga até o dia seguinte): registre no `docs/status.md` onde parou e avise o Marcos. Não tente contornar a cota.
- Três tentativas sem sucesso no mesmo problema: pare, explique o que tentou e pergunte ao Marcos como prosseguir.

---

## 3. Etapas

### Essencial (etapas 0 a 5)

É o projeto completo e apresentável. Cada etapa fecha com código na `main`, CI verde, deploy em dev funcionando, o "Pronto quando" provado e o guia escrito.

| Etapa | Entrega | Pronto quando |
|---|---|---|
| **0. Fundação** | Repositório, bundle com dev e prod, CI/CD, Lakebase com o core de crédito, gerador com as regras 1 a 6, teste dos recursos da Free Edition | Um PR com CI verde faz deploy em dev, e a mesma seed gera os mesmos números |
| **1. Ingestão** | Extração incremental do Lakebase, Auto Loader nos arquivos mensais, gerador com as regras 7 a 12 | Rodar a ingestão duas vezes seguidas não duplica nenhuma linha |
| **2. Silver** | Lakeflow pipeline com expectations, quarentena e SCD tipo 2 | Uma mudança de renda no Lakebase vira uma nova versão na `dim_cliente` |
| **3. Gold e orquestração** | Estrela Kimball, 3 produtos de dados com contrato, reconciliação entre fontes, job único, testes de integração e de qualidade | A reconciliação fecha em 100% (ou cada diferença é explicada por uma regra conhecida), e reparar uma execução do job não duplica dados |
| **4. Otimização e governança** | Liquid clustering, análise de desempenho, permissões, máscaras, filtros de linha e tags | A consulta mais lenta melhora, com evidência no query profile, e a máscara de CPF funciona por grupo |
| **5. Semântica e consumo** | Metric views, dashboard AI/BI com Genie, synced table e app no Databricks Apps | Dashboard, app e Gold mostram os mesmos números |

### Bônus (depois do essencial, em qualquer ordem)

| Bônus | Entrega | Pronto quando |
|---|---|---|
| **Azure** (`/bonus-azure`) | Target no Azure Databricks com ADLS Gen2, access connector, external location, Key Vault, Azure Monitor e federação OIDC no CI | O deploy no Azure acontece sem nenhuma credencial guardada, e os recursos são apagados no fim |
| **IA aplicada** (`/bonus-ia`) | `ai_classify` nas anotações de cobrança e um agente RAG sobre a Resolução CMN 4.966, com MLflow Tracing | O agente passa no conjunto de 30 perguntas de teste |
| **Operação** (`/bonus-operacao`) | Observabilidade, data profiling, alertas, runbook completo, README final e roteiro de apresentação | Alguém de fora consegue rodar o projeto só com o README |

Os bônus só começam depois que a etapa 5 fechar, a não ser que o Marcos peça outra ordem.

---

## 4. Arquitetura

```
 Gerador (Python, seed fixa, 12 regras)
   ├──> Lakebase (Postgres): clientes, propostas, contratos, parcelas, pagamentos, eventos_cobranca
   └──> Volume UC: bureau_mensal.csv, scr_mercado_mensal.csv
          │
 Bronze ──┤ extração incremental por updated_at (Lakebase) + Auto Loader (arquivos)
          │
 Silver ──┤ Lakeflow pipeline: expectations, quarentena, SCD tipo 2 com AUTO CDC
          │
 Gold ────┤ estrela Kimball + produtos de dados (carteira_por_safra, inadimplencia_over90,
          │ provisao_perda_esperada) + reconciliação entre fontes
          │
 Consumo ─┴ metric views → dashboard AI/BI + Genie | synced table → app (Databricks Apps)

 Atravessa tudo: Git + CI/CD (GitHub Actions + bundles) · Unity Catalog (permissões, tags,
 máscaras, linhagem)
```

### Orquestração

Um único Lakeflow Job, nesta ordem:
simular o dia → extrair do Lakebase e ingerir os arquivos → pipeline Silver/Gold → testes de qualidade → sincronizar a tabela servida ao app.

Cada tarefa tem retries, timeout e alerta de falha por e-mail. **Toda tarefa é idempotente**: reparar uma execução não duplica dados.

### Estrutura do repositório

Crie cada pasta quando ela for necessária, não antes.

```
credit-lakehouse/
  databricks.yml          bundle com targets dev e prod (catálogos ou schemas separados)
  resources/              job, pipeline, dashboard e app declarados como código
  src/credit_lakehouse/   extração, Silver, Gold e produtos
  generator/              simulador do core de crédito e dos arquivos mensais
  semantic/               metric views em YAML
  app/                    app de consulta (Databricks Apps)
  contracts/              contratos de dados em YAML
  tests/unit/  tests/integration/  tests/data_quality/  tests/acceptance/
  docs/status.md  docs/adr/  docs/guia/  docs/evidencias/  docs/runbook.md
```

---

## 5. Passos do Marcos

Algumas coisas só ele pode fazer, porque envolvem a conta, a identidade ou os segredos dele. Para cada uma:

- peça no começo da etapa, com o **comando exato** e o motivo em uma linha;
- registre em `docs/status.md`, na seção "Pendências do Marcos", e risque quando ele confirmar;
- nunca peça para ele colar um segredo no chat. Ele digita os segredos direto no terminal (`gh secret set NOME` pede o valor sem mostrar) ou na interface web.

| Quando | O que o Marcos faz |
|---|---|
| Etapa 0 | Instalar as ferramentas que faltarem (você mostra os comandos), `gh auth login`, `databricks auth login` com o perfil `credit-lakehouse` |
| Etapa 0 | Gerar o segredo OAuth do service principal na interface e gravar os secrets do GitHub com `gh secret set` |
| Etapa 0 | Criar o projeto do Lakebase pela interface, **se** não for possível declará-lo no bundle (confira na doc) |
| Etapa 3 | Informar o e-mail que recebe os alertas de falha do job |
| Release | Aprovar o deploy em prod no environment `prod` do GitHub |
| Bônus Azure | Ativar o Azure for Students com o e-mail da faculdade e fazer `az login` |
| Bônus IA | Baixar o PDF da Resolução CMN 4.966 no site do Banco Central e colocar no Volume (a Free Edition não acessa a internet livremente) |

---

## 6. Restrições da plataforma

### Databricks Free Edition

- Só **serverless**. Sem clusters clássicos e sem RDD; Spark Connect com modo ANSI.
- Jobs: até **5 tarefas simultâneas**. Pipelines: **1 ativo por tipo**.
- **1 SQL warehouse**, tamanho 2X-Small.
- **Lakebase**: 1 projeto, com compute que escala a zero.
- **Databricks Apps**: até 3; cada app para 24 h depois de iniciado e pode ser reiniciado.
- **Databricks AI Search**: 1 endpoint.
- **Saída de internet** restrita a domínios confiáveis.
- **Sem console de conta**: sem federação OIDC do GitHub; o schema `system.lakeflow` precisa de admin de conta.
- Lakeflow Connect com conectores CDC: sem suporte.
- Change Data Feed do Lakebase: exige catálogo em external location, indisponível.
- Estourar a cota desliga o compute até o dia seguinte; dados e configurações ficam.
- Conta inativa por muito tempo pode ser apagada: **o repositório é a fonte da verdade**, e tudo se recria com um deploy do bundle.

Referência: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations (confira se a página mudou).

### Não confirmado: testar na etapa 0

A página de limites não lista estes recursos como indisponíveis, mas ninguém confirmou que funcionam na Free Edition. A etapa 0 testa cada um e registra o resultado no ADR 0002.

- [ ] Criar catálogos novos (para separar dev e prod)
- [ ] Criar grupos no workspace
- [ ] Row filters e column masks
- [ ] ABAC com governed tags
- [ ] Metric views
- [ ] Genie Agents com instruções
- [ ] System tables (custo, jobs)
- [ ] Criar service principal com segredo OAuth
- [ ] Declarar o Lakebase no bundle; registrar o banco do Lakebase no Unity Catalog
- [ ] Synced table do Lakebase
- [ ] Databricks Apps lendo o Lakebase

### Planos B combinados

| Risco | Plano B |
|---|---|
| Não dá para criar catálogos | Um catálogo só, com schemas prefixados (`dev_bronze`, `prod_bronze`...) controlados por variável do bundle |
| Não dá para criar grupos | Testar máscaras e filtros com `current_user()` e uma tabela de mapeamento; explicar a limitação no guia |
| Sem federação OIDC | CI com service principal + OAuth M2M; se não der, token em secret do GitHub. OIDC no bônus Azure |
| Sem `system.lakeflow` | Observabilidade pelo event log do pipeline e pelo histórico de execuções do job |
| Cota estourada | Volumes pequenos no gerador; uma execução do job por dia |
| Sem CDF do Lakebase | Extração por `updated_at` |
| App para após 24 h | Reiniciar antes de demonstrar; GIF curto no README |
| Metric views, Genie ou synced table indisponíveis | Views SQL comuns como camada semântica; app lendo a Gold pelo SQL warehouse; registrar no ADR |

---

## 7. Guia de cada etapa (`docs/guia/etapa-N.md`)

O Marcos não programou junto, então o guia é como ele aprende o projeto e consegue explicá-lo numa entrevista. Escreva em português, para alguém que já domina PySpark e SQL mas ainda não conhece os recursos novos.

**Regras de escrita**
- Nunca jogue um termo técnico sem explicar: o que é, para que serve e um exemplo.
- Exemplos em **PySpark direto**: nada de converter para pandas, nada de otimização fora do foco.
- Trechos de código não óbvios são explicados **linha a linha**.
- Use diagramas em Mermaid (o GitHub mostra como imagem) para fluxos e modelos.
- Cite a URL da doc oficial em cada afirmação importante. Se algo não foi confirmado, diga.
- Simples, mas não raso: cada seção precisa ser correta e completa.

**Estrutura**

```
# Etapa N — título

## Em uma frase
O que esta etapa entrega e por que ela existe no projeto.

## O desenho
Diagrama Mermaid do que foi construído e de como os dados passam.

## Os conceitos
Para cada conceito da etapa (veja conceitos.md): o que é, como funciona,
onde aparece no projeto (arquivo e linha) e o link da doc.

## Como o código funciona
As 2 ou 3 peças principais, com o trecho real do repositório explicado linha a linha.

## As decisões
Cada escolha relevante: alternativas, o que foi escolhido, por quê, e o link do ADR.

## O que deu errado e como foi resolvido
Problemas reais desta etapa (erros, limites da Free Edition, planos B).

## Como provar que funciona
O "Pronto quando", o teste de aceite e como rodá-lo.

## Como explicar numa entrevista
Um roteiro de 2 minutos: problema, solução, uma alternativa descartada e o porquê.

## Perguntas que podem cair
5 a 8 perguntas de entrevista sobre a etapa, com a resposta curta.

## Para fixar (opcional)
2 ou 3 exercícios pequenos para o Marcos refazer sozinho, se quiser.
```

---

## 8. Engenharia profissional

- **Branch protegida**: a `main` só recebe PR com CI verde. Nada de push direto.
- **Conventional Commits** (`feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `ci:`), com template de PR.
- **Idioma**: nomes de tabelas como na especificação (em português). Código, commits, PRs e README em inglês.
- **Python**: `uv` para dependências, layout `src/`, `ruff` para lint e formatação, `pytest`. Registre essas escolhas no ADR 0001.
- **CI em todo PR**: ruff, testes unitários e `databricks bundle validate`. A partir da etapa 3, também os testes de integração num schema descartável.
- **CD após o merge**: deploy em dev e uma execução de ponta a ponta.
- **Release**: uma tag `v*` faz deploy em prod, com aprovação manual do Marcos no environment `prod` do GitHub.
- **Testes**: unitários (funções puras; Databricks Connect com serverless quando precisar de Spark), integração (schema descartável), qualidade (contra as tabelas publicadas) e aceite (o "Pronto quando" de cada etapa).
- **Documentação**: README em inglês com diagrama, decisões e como rodar; um ADR curto por escolha relevante; um guia por etapa.

### Problemas que não podem se repetir

Lições de um projeto anterior (não copie código dele, só as lições):

- Target `prod` apontando para o mesmo catálogo de `dev`.
- Camadas em jobs separados, sem dependência entre elas.
- CI autenticando com token pessoal.
- Nada promovendo para prod.
- Silver e Gold sobrescrevendo tudo a cada execução, sem MERGE incremental.
- Pasta de testes de qualidade vazia.
- Sem SCD, sem permissões, sem máscaras, sem monitoramento.

---

## 9. Limites de segurança

- **Nunca** leia, imprima, grave ou faça commit de credenciais (`.env`, `~/.databrickscfg`, tokens, segredos OAuth). Segredos vivem em secrets do GitHub ou, no bônus Azure, no Key Vault.
- **Nunca** faça deploy em `prod` pela máquina. Prod só recebe versão marcada (`v*`) pelo CD, com aprovação do Marcos.
- **Nunca** faça push direto na `main` nem `push --force` em branch compartilhada.
- **Nunca** coloque no repositório dados, regras internas, nomes de sistemas ou documentos de um empregador real. Só dados fictícios e regras públicas. CPFs gerados são fictícios, mesmo com dígito verificador válido.
- Antes de apagar recursos (`bundle destroy`, tabelas, schemas, recursos na Azure), confirme com o Marcos, exceto schemas descartáveis de teste criados pela própria execução.

---

## 10. Nomes de produto

Use **só os nomes atuais**, no código, nos comentários e nos guias.

| Nome antigo | Nome atual |
|---|---|
| Databricks Asset Bundles (DABs) | **Declarative Automation Bundles** (a CLI continua `databricks bundle ...`) |
| Workflows / Databricks Jobs | **Lakeflow Jobs** |
| Delta Live Tables (DLT) | **Lakeflow pipelines** (a doc fica em `/ldp/`) |
| `apply_changes` | **AUTO CDC** (`create_auto_cdc_flow`) |
| Genie Spaces | **Genie Agents** |
| Databricks Assistant | **Genie Code** |
| Vector Search | **Databricks AI Search** |
| Lakehouse Monitoring | **data profiling** |
| Delta Sharing | **OpenSharing** |

---

## 11. Formatos

### ADR (`docs/adr/NNNN-titulo.md`)

```
# NNNN. Título da decisão
Status: proposto | aceito | substituído por NNNN
Contexto: o problema e as restrições (2 a 4 linhas)
Opções: cada alternativa com prós e contras
Decisão: o que foi escolhido e por quê
Consequências: o que fica mais fácil, o que fica mais difícil
Fontes: URLs da doc oficial
```

### `docs/status.md`

```
# Status do credit-lakehouse

| Etapa | Status | PRs | Guia |
|---|---|---|---|
| 0. Fundação | não iniciada / em andamento / concluída | #1, #2 | docs/guia/etapa-0.md |
...

## Onde paramos
Uma ou duas frases sobre o ponto exato em que o trabalho parou.

## Pendências do Marcos
- [ ] passo, comando e motivo

## Não confirmado
- recurso: o que se sabe, o que falta testar
```

### Descrição de PR

O que muda · Por quê · Como testar · ADR relacionado · Checklist (testes, ruff, bundle validate, nenhum segredo no diff).
