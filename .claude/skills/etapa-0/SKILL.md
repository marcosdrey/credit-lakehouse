---
description: Etapa 0 do credit-lakehouse (Fundação) - repositório, bundle dev/prod, CI/CD, Lakebase, gerador com as regras 1 a 6 e teste dos recursos da Free Edition.
disable-model-invocation: true
---

# Etapa 0 — Fundação

**Pronto quando:** um PR com CI verde faz deploy em dev, e a mesma seed gera os mesmos números.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos desta etapa: linhas "Etapa 0" de `.claude/referencia/conceitos.md`.

## 1. Pré-requisitos e passos do Marcos (peça tudo de uma vez, no começo)

1. Verifique o que já está instalado: `git --version`, `gh --version`, `databricks --version`, `uv --version`, `python3 --version`. Para o que faltar, mostre ao Marcos o comando de instalação oficial para o sistema dele (pergunte qual é, se não souber). A versão da CLI do Databricks precisa suportar `databricks bundle`; confira na doc qual é a mínima.
2. Peça ao Marcos:
   - `gh auth login` (conta do GitHub dele);
   - `databricks auth login --host <URL do workspace da Free Edition> --profile credit-lakehouse` (login no navegador);
   - a URL do workspace, se você ainda não souber.
3. Confirme com `gh auth status` e `databricks current-user me --profile credit-lakehouse`, sem imprimir tokens.

## 2. Repositório

- Se a pasta ainda não for um repositório: `git init`, faça o primeiro commit (arquivos base abaixo) e crie o repositório `credit-lakehouse` **público** já enviando a `main`, com `gh repo create credit-lakehouse --public --source=. --push` (o Claude Code pede a confirmação do Marcos). Esse é o único push direto na `main` do projeto: o `settings.json` bloqueia os outros.
- Arquivos base: `.gitignore` (Python, `.databricks/`, `.env*`, `scratch/`), `README.md` inicial em inglês, `LICENSE` (MIT; registre a escolha no ADR 0001), `.github/pull_request_template.md`, `pyproject.toml` com `uv`, `ruff` e `pytest`.
- **ADR 0001**: layout do projeto Python (`src/`), gerenciador (`uv`), lint (`ruff`), convenções (Conventional Commits, idioma).
- Proteção da `main`: exija PR e o check do CI. Use `gh api` (peça confirmação) e confira na doc do GitHub a forma atual (branch protection ou ruleset).
- Crie `docs/status.md` no formato da seção 11 do CLAUDE.md.

A partir daqui, tudo entra por PR.

## 3. Teste dos recursos da Free Edition (ADR 0002)

Antes de desenhar o bundle, descubra o que a Free Edition permite. Para cada item do checklist "Não confirmado" da seção 6 do CLAUDE.md:

- tente na prática, com a CLI ou com um script em `tools/probe/` executado no workspace (por exemplo, `CREATE CATALOG`, criar um grupo, criar uma função de máscara numa tabela de teste, `CREATE VIEW ... WITH METRICS` se a doc confirmar a sintaxe, consultar `system.billing.usage`);
- limpe tudo o que criou para testar;
- registre o resultado no **ADR 0002 — Recursos da Free Edition**: funciona / não funciona / não testável ainda, com a evidência (mensagem de erro ou saída) e o plano B adotado.

Atualize a seção "Não confirmado" do `docs/status.md` com o que sobrou.

## 4. Bundle com dev e prod

- `databricks.yml` com os targets `dev` (`mode: development`) e `prod` (`mode: production`), cada um apontando para o **seu** catálogo (ou para schemas prefixados, se o ADR 0002 mostrar que não dá para criar catálogos).
- Variáveis do bundle para catálogo, schemas e profile. Nada de caminho pessoal fixo no código.
- Confira na doc de configuração de bundles a sintaxe atual dos targets, das variáveis e dos `run_as`/permissões em prod.
- `databricks bundle validate -t dev` e `-t prod` precisam passar.

## 5. CI/CD

- **Service principal para o CI** (veja a doc de variáveis de autenticação). Crie o service principal pela CLI (peça confirmação), dê só as permissões necessárias e peça ao Marcos para **gerar o segredo OAuth na interface** e gravar os secrets direto no terminal:
  ```
  gh secret set DATABRICKS_HOST
  gh secret set DATABRICKS_CLIENT_ID
  gh secret set DATABRICKS_CLIENT_SECRET
  ```
  O `gh secret set` pede o valor sem mostrar na tela. Se a Free Edition não permitir segredo OAuth para service principal, use o plano B da seção 6 e registre no ADR 0003.
- `.github/workflows/ci.yml` (em todo PR): `uv sync`, `ruff check`, `ruff format --check`, `pytest tests/unit`, `databricks bundle validate -t dev`.
- `.github/workflows/cd.yml` (push na `main`): `databricks bundle deploy -t dev` e uma execução do job do gerador.
- `.github/workflows/release.yml` (tag `v*`): deploy em `prod` com `environment: prod`. Crie o environment `prod` no GitHub com o Marcos como aprovador obrigatório (peça confirmação antes de mexer nas configurações do repositório).
- Use a action oficial de setup da CLI do Databricks indicada na doc de CI/CD com GitHub Actions.
- **ADR 0003**: autenticação do CI e fluxo de promoção dev → prod.

## 6. Lakebase (core de crédito)

- Confira na doc se o projeto do Lakebase pode ser declarado no bundle. Se puder, declare. Se não, peça ao Marcos para criá-lo na interface com o nome `credit-core` e registre o passo no `docs/status.md`.
- Crie as tabelas do core (`clientes`, `propostas`, `contratos`, `parcelas`, `pagamentos`, `eventos_cobranca`, `sim_relogio`) com DDL idempotente (`CREATE TABLE IF NOT EXISTS`), chave primária e `updated_at` em todas. O DDL roda como primeira tarefa do job do gerador.
- Autenticação do gerador no Lakebase: siga a doc oficial (credencial OAuth gerada pelo SDK, sem senha fixa). Nenhum segredo no código.
- Registre o banco do Lakebase no Unity Catalog (doc "register-uc") como catálogo somente leitura. É ele que a etapa 1 lê.
- Separe dev e prod também no Lakebase (bancos ou schemas distintos; confira o que a Free Edition permite com 1 projeto e registre no ADR 0004).

## 7. Gerador com as regras 1 a 6

Leia `.claude/referencia/dominio.md`. Implemente em `generator/`:

- relógio simulado guardado em `sim_relogio`; cada execução avança um dia e continua de onde parou;
- aleatoriedade derivada da seed base + data simulada, para que o resultado não dependa da ordem das chamadas;
- regras 1 (perfil e renda assimétrica), 2 (score), 3 (produtos), 4 (taxa com spread por score), 5 (aprovação com limite de 30% da renda e score mínimo, recusas registradas) e 6 (Tabela Price);
- CPF fictício com dígito verificador válido;
- parâmetro de carga inicial (gerar N dias de uma vez), com volumes pequenos por padrão;
- gravação idempotente no Lakebase (rodar o mesmo dia duas vezes não duplica).

Testes unitários em `tests/unit/`:
- PMT da Tabela Price contra valores calculados à mão;
- dígito verificador do CPF;
- regra de aprovação nos limites (exatamente 30%, score no mínimo);
- **determinismo**: duas execuções com a mesma seed e a mesma data geram exatamente os mesmos registros (compare um hash).

Job `gerador` no bundle (tarefa de DDL → tarefa de simulação), serverless, com parâmetros de seed e de dias.

## 8. Pronto quando

`tests/acceptance/test_etapa_0.py`:
1. roda o gerador em dev duas vezes, do mesmo ponto de partida e com a mesma seed, em schemas descartáveis;
2. compara contagens e um hash dos dados: precisam ser idênticos;
3. confere que o último deploy de dev veio do CD do último PR com CI verde (`gh run list`).

Guarde a saída em `docs/evidencias/etapa-0.md`.

## 9. Guia

`docs/guia/etapa-0.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- o que é um bundle, como os targets dev e prod se separam e por que isso evita o erro do projeto anterior;
- o fluxo PR → CI → merge → CD → tag → aprovação → prod, num diagrama Mermaid;
- service principal e OAuth M2M explicados do zero, e por que não usar token pessoal;
- o que é o Lakebase e por que ele substitui um Postgres externo;
- como o gerador garante determinismo, com o trecho real do código;
- a Tabela Price, com um exemplo numérico;
- o resultado do ADR 0002 (o que a Free Edition permite).
