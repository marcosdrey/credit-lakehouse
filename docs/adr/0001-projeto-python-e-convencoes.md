# 0001. Layout do projeto Python, ferramentas e convenções

Status: aceito

Contexto: o repositório começa vazio e vai rodar código em dois lugares: na máquina (testes, lint, CLI do Databricks) e no compute serverless do Databricks (gerador e pipelines). Precisamos de um empacotamento que funcione nos dois, de um lint rápido e de convenções que deixem o histórico legível para quem avalia o portfólio.

Opções:
- **Gerenciador**: `pip` + `requirements.txt` (simples, sem lockfile confiável); Poetry (maduro, mais lento, backend próprio); **`uv`** (rápido, lockfile `uv.lock`, padrão PEP 621, já citado na doc de bundles como `uv build --wheel`).
- **Layout**: arquivos soltos na raiz (import acidental do diretório de trabalho); **`src/`** (o pacote só é importável depois de instalado, o que pega erro de empacotamento cedo).
- **Lint/format**: flake8 + black + isort (três ferramentas); **`ruff`** (uma ferramenta, lint e formatação).
- **Testes**: unittest; **`pytest`** (fixtures, marcadores, saída melhor).
- **Licença**: nenhuma (ninguém pode reutilizar legalmente); Apache-2.0; **MIT** (curta, permissiva, comum em portfólio).

Decisão:
- `uv` para dependências e build; `pyproject.toml` como única configuração.
- Layout `src/` para o pacote `credit_lakehouse`. O gerador fica em `generator/` (pasta pedida pela arquitetura) e entra no mesmo wheel pelo `hatchling` (`packages = ["src/credit_lakehouse", "generator"]`).
- `ruff` (lint + format, linha de 100), `pytest` com marcador `acceptance` para os testes que precisam do workspace.
- Dependências do Lakebase (`psycopg`, `databricks-sdk`) ficam num extra opcional `lakebase`, para que os testes unitários rodem sem elas.
- Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `ci:`); branch `etapa-N/<assunto>`; merge por squash.
- Idioma: código, commits, PRs e README em inglês; nomes de tabelas como no domínio (português); guias, ADRs e status em português.
- Licença MIT.

Consequências:
- Mais fácil: um comando (`uv sync`) monta o ambiente; o CI usa o mesmo lockfile; o wheel é o mesmo na máquina e no job.
- Mais difícil: quem não conhece `uv` precisa aprender os comandos (`uv sync`, `uv run`); o pacote `generator` na raiz exige a configuração explícita do hatchling.

Fontes:
- https://docs.databricks.com/aws/en/dev-tools/bundles/library-dependencies (artefato `whl` com `build: uv build --wheel`)
- https://docs.astral.sh/uv/
- https://docs.astral.sh/ruff/
- https://www.conventionalcommits.org/en/v1.0.0/
