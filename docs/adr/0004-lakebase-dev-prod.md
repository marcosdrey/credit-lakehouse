# 0004. Lakebase: um projeto, uma branch por ambiente, infraestrutura compartilhada fora do bundle

Status: aceito

Contexto: o core de crédito fictício vive no Lakebase (Postgres gerenciado). A Free Edition permite **um** projeto Lakebase por conta, então dev e prod precisam dividir o mesmo projeto. Além disso, o modo `development` do bundle exige o nome do usuário em caminhos e prefixos, para isolar cada pessoa que faz deploy. Objetos únicos e compartilhados, como o projeto e os catálogos de ambiente, não cabem nesse modelo.

Opções para separar dev e prod dentro de um projeto:
- **Schemas diferentes no mesmo banco**: simples, mas dev e prod dividem compute e armazenamento, e um erro em dev pode afetar prod.
- **Bancos diferentes na mesma branch**: mesma divisão de compute.
- **Uma branch por ambiente** (`production` e `dev`), que é o que a doc sugere. Cada branch tem compute, bancos e papéis próprios; a branch `dev` nasce como cópia da `production`.

Opções para criar o projeto, as branches e os catálogos:
- **No bundle** (`postgres_projects`, `postgres_branches`, `postgres_catalogs`, `catalogs`): cada target tem o próprio state, então dev e prod tentariam ser donos do mesmo projeto, e um `bundle destroy -t dev` apagaria o banco de prod. O modo development também recusa catálogos e caminhos sem o nome do usuário.
- **Pela interface**: funciona, mas não fica registrado no repositório.
- **Script idempotente versionado** (`tools/bootstrap.py`): confere antes de criar, pode rodar quantas vezes quiser e recria tudo se a conta da Free Edition for apagada.

Decisão:
- Projeto `credit-core` (Postgres 17) com as branches `production` (prod) e `dev` (dev), cada uma com o endpoint `primary` e o banco `databricks_postgres`. As tabelas ficam no schema Postgres `credit_core`.
- O `tools/bootstrap.py` cria o que é único e compartilhado: o projeto, as branches, o papel Postgres do service principal do CI nas duas branches, os catálogos `credit_dev`/`credit_prod` com grants para o service principal, e os catálogos somente leitura `credit_core_dev`/`credit_core_prod`, registrados a partir do banco de cada branch.
- O bundle cuida do que pertence a cada deploy: schemas `bronze`/`silver`/`gold` (prefixados por usuário em dev), o job do gerador e, nas próximas etapas, pipelines, dashboard e app.
- O gerador autentica com token OAuth gerado pelo SDK para a identidade que o executa (`w.postgres.generate_database_credential`), sem senha guardada.
- Os testes de aceite usam schemas Postgres descartáveis (`tmp_*`) na branch `dev`.

Consequências:
- Mais fácil: dev e prod isolados em compute e dados; tudo se recria com `bootstrap` + `bundle deploy`; o service principal só recebe o que precisa.
- Mais difícil: há dois passos de provisionamento (bootstrap e bundle), e o README precisa explicar a ordem. O limite de 512 MB por branch obriga a manter volumes pequenos (cerca de 30 MB por ano simulado hoje).

Fontes:
- https://docs.databricks.com/aws/en/oltp/projects/manage-projects
- https://docs.databricks.com/aws/en/oltp/projects/authentication
- https://docs.databricks.com/aws/en/oltp/projects/register-uc
- https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
