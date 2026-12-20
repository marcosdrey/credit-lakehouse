# 0003. Autenticação do CI e fluxo de promoção dev → prod

Status: aceito

Contexto: o projeto anterior autenticava o CI com token pessoal e não promovia nada para prod. A Free Edition não tem console de conta, então a federação OIDC do GitHub (sem segredo nenhum) não está disponível. O CI precisa validar e fazer deploy do bundle sem depender da identidade do Marcos.

Opções:
- **Token pessoal (PAT) do Marcos**: simples, mas o CI age como ele, com todas as permissões dele, e o token morre quando ele sai. Foi o erro do projeto anterior.
- **Federação OIDC (workload identity federation)**: nenhum segredo guardado. Exige configurar a política de federação do service principal, o que a Free Edition não permite sem console de conta. Fica para o bônus Azure.
- **Service principal com OAuth M2M**: uma identidade só do CI, com segredo OAuth (até 730 dias) guardado em secret do GitHub. A CLI troca o segredo por um token de curta duração a cada execução.

Decisão: service principal `credit-lakehouse-ci` com OAuth M2M. Os secrets do GitHub são `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` e `DATABRICKS_CLIENT_SECRET`, as variáveis que a CLI e o SDK leem sozinhos. O segredo é gerado pelo Marcos na interface e digitado direto no `gh secret set`; nunca passa pelo chat nem pelo repositório.

Scopes do segredo: neste workspace a tela de geração exige escolher scopes (a doc diz que um segredo sem scope acessa tudo, mas a interface não permite deixar vazio). Foram escolhidos, em "Other APIs": `workspace`, `files`, `jobs`, `pipelines`, `unity-catalog`, `identity`, `postgres`, `sql`, `dashboards` e `apps`. Ficaram de fora os de alto privilégio (`access-management`, `authentication`). Os quatro últimos já cobrem as etapas 2 a 5, porque o scope não muda depois de gerado. A doc não diz quais scopes cada comando `databricks bundle` usa; o conjunto foi provado na prática pelo CI e pelo CD verdes de 2026-12-20. Se uma etapa futura falhar com erro de scope, gera-se um segredo novo com o scope que faltou e se atualiza esta lista.

Fluxo de promoção:
1. **PR** → `ci.yml`: `ruff check`, `ruff format --check`, `pytest tests/unit`, `bundle validate -t dev` e `-t prod`.
2. **Merge na `main`** (só por PR com CI verde, pela proteção da branch) → `cd.yml`: `bundle deploy -t dev` e uma execução do job `gerador`.
3. **Tag `v*`** → `release.yml`, no environment `prod` do GitHub, que exige a aprovação do Marcos → `bundle deploy -t prod`.

Separação dev × prod:
- dev: `mode: development`, catálogo `credit_dev`, schemas com o prefixo de quem fez o deploy, branch `dev` do Lakebase, job pausado e com o nome prefixado.
- prod: `mode: production`, catálogo `credit_prod`, branch `production`, `run_as` e `root_path` do service principal. Deploy em prod pela máquina é bloqueado no `.claude/settings.json`.

Consequências:
- Mais fácil: auditoria (tudo o que o CI faz aparece como `credit-lakehouse-ci`); revogar é apagar um segredo; prod nunca recebe código que não passou por PR, CI e aprovação.
- Mais difícil: o segredo expira (máximo 730 dias) e precisa ser renovado; o service principal precisa de papel no Lakebase e de grants nos catálogos (feitos pelo `tools/bootstrap.py`).

Fontes:
- https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m
- https://docs.databricks.com/aws/en/dev-tools/ci-cd/github
- https://docs.databricks.com/api/workspace/scopes
- https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes
- https://docs.github.com/en/actions/deployment/targeting-different-environments/using-environments-for-deployment
