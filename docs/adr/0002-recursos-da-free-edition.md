# 0002. Recursos da Free Edition

Status: aceito

Contexto: a página de limites da Free Edition não lista como indisponíveis vários recursos que o projeto usa nas etapas 0 a 5, mas também não garante que funcionem. Antes de desenhar o bundle, testamos cada um na prática, no workspace do projeto, em 19/12/2026, com a CLI v1.32.0 e o SDK Python 0.176.0. Os testes criam objetos com prefixo `probe_` e apagam tudo no fim (conferido depois: nenhuma sobra).

Como reproduzir:
- `DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/probe/probe_free_edition.py`
- `DATABRICKS_CONFIG_PROFILE=credit-lakehouse uv run python tools/probe/probe_synced_table.py`
- grupos e service principal: `databricks groups create/delete` e `databricks service-principals create`

## Resultado

| Recurso | Resultado | Evidência | Plano B |
|---|---|---|---|
| Criar catálogos novos | funciona | `CREATE CATALOG probe_catalog_0163b0` + `CREATE SCHEMA` ok (catálogo padrão: `workspace`) | não precisa |
| Criar grupos no workspace | funciona, **pela API SCIM de conta** (corrigido na etapa 4) | `databricks groups create` cria um grupo **local do workspace**: o `is_member()` o reconhece, mas o Unity Catalog não (`GRANT` falha com `PRINCIPAL_DOES_NOT_EXIST` e `is_account_group_member()` devolve `false`). Um `POST /api/2.0/account/scim/v2/Groups` feito pelo host do workspace cria um grupo de **conta**, que aceita `GRANT` na hora; o novo membro aparece no `is_account_group_member()` alguns minutos depois. Os grupos `analistas` e `engenharia` são criados assim pelo `tools/bootstrap.py` | não precisa |
| Column masks | funciona | `ALTER TABLE ... ALTER COLUMN cpf SET MASK`; a consulta devolveu `***.***.***-**` | não precisa |
| Row filters | funciona | `ALTER TABLE ... SET ROW FILTER`; 1 de 2 linhas visível | não precisa |
| ABAC com governed tags | funciona | tag policy criada pela API, `SET TAGS` na coluna e `CREATE POLICY ... COLUMN MASK ... MATCH COLUMNS has_tag(...)`; a renda voltou `NULL`. Na 1ª tentativa a política falhou com `Unknown tag policy key` porque a tag recém-criada ainda não tinha propagado; esperar 30 s resolveu | não precisa |
| Metric views | funciona | `CREATE VIEW ... WITH METRICS LANGUAGE YAML` com `version: 1.1`; `MEASURE(renda_total)` agregou por agência | não precisa |
| Genie Agents com instruções | funciona | `genie_agents.create_genie_agent` com instrução de texto criou `agents/01f1fbfa...`. O id da instrução precisa ter 32 caracteres hexadecimais | não precisa |
| System tables de custo | funciona | `system.billing.usage` legível (14.242 linhas) | não precisa |
| System tables de jobs (`system.lakeflow`) | funciona | `system.lakeflow.jobs` legível (26 linhas). A seção 6 do CLAUDE.md previa que exigiria admin de conta; não exigiu | não precisa |
| Service principal | funciona | `databricks service-principals create --display-name credit-lakehouse-ci` criou o SP com `workspace-access` e `databricks-sql-access` | não precisa |
| Segredo OAuth do service principal | funciona pela doc; confirmação prática quando o CI autenticar | a doc diz que admin de workspace gera o segredo em Settings → Identity and access, sem console de conta | token em secret do GitHub (ADR 0003) |
| Lakebase no bundle | parcial | o bundle aceita `postgres_projects`, `postgres_branches`, `postgres_catalogs` e `postgres_roles` (CLI ≥ 1.x), mas o projeto é único por conta e compartilhado por dev e prod; ver ADR 0004 | projeto, branches e registro no UC pelo `tools/bootstrap.py` |
| Registrar o banco do Lakebase no UC | funciona | `credit_core_dev` e `credit_core_prod` criados; `SELECT count(*) FROM credit_core_dev.credit_core.clientes` = 5000 pelo SQL warehouse | não precisa |
| Synced table do Lakebase | funciona | tabela Delta `credit_dev.probe_sync_14ccca.produtos` sincronizada (SNAPSHOT) para o Postgres em 37 s; 2 linhas lidas de volta | não precisa |
| Databricks Apps lendo o Lakebase | não testado ainda | o schema do bundle traz `postgres` (branch, database, permission) como recurso de app; o teste prático fica para a etapa 5, para não gastar uma das 3 vagas de app com um app vazio | app lendo a Gold pelo SQL warehouse |

Achados que não estavam no checklist:
- (etapa 1, 20/12/2026) O metastore aceita no máximo **50 Volumes no total**, somando todos os catálogos da conta. O erro é `Cannot create 1 Volume(s) in Metastore ... (estimated count: 53, limit: 50)`. Nesta conta, outros projetos já ocupam mais de 40. O bundle usa 2 Volumes por deploy (`landing/arquivos` e `bronze/autoloader`), e os testes de aceite não criam nenhum (usam subpastas `_tests/` nos Volumes do bundle). Volumes apagados continuam na contagem por um tempo: com 44 visíveis, a contagem estimada ficou em 53 depois de os testes criarem e apagarem 8.
- (etapa 3, 20/12/2026) O metastore aceita no máximo **500 tabelas no total**, somando todos os catálogos da conta (`UC_RESOURCE_QUOTA_EXCEEDED`, contagem estimada 504/500). A contagem inclui as tabelas internas dos pipelines: o schema Silver de dev mostra 13 tabelas e conta 33. Também inclui as tabelas espelhadas do Lakebase registrado no UC. O uso real aparece em `w.resource_quotas.list_quotas()` (`table-quota`). Depois de apagar 7 schemas de teste esquecidos no Lakebase, a contagem caiu para 337, mais do que as 42 tabelas deles: a contagem é recalculada de tempos em tempos. Por isso, os testes de ponta a ponta usam um sandbox **persistente** e esvaziado (`tests/sandbox.py`), em vez de criar e apagar schemas.
- Cada branch do Lakebase tem limite de **512 MB** (`branch_logical_size_limit_bytes: 536870912`). O volume do gerador fica em torno de 30 MB por ano simulado.
- A CLI v0.298 não tinha `postgres_catalogs`; a v1.x tem. O bundle exige `databricks_cli_version >= 1.30.0`.
- (etapa 4, 20/12/2026) Governed tags: a tag `pii` é criada pela API (`w.tag_policies.create_tag_policy`), mas a permissão **ASSIGN** sobre ela, que o service principal do CI precisa para marcar colunas, só se dá pela interface (Catalog → Govern → Governed Tags → pii → Permissions). A doc não oferece SQL nem API. `ALL PRIVILEGES` num catálogo não inclui `MANAGE`, que as políticas ABAC exigem: o `bootstrap.py` dá `MANAGE` ao service principal à parte.
- (etapa 4) Máscaras de coluna valem também para o **dono** da tabela (testado: o dono viu o CPF mascarado). Tags em colunas de tabelas de pipeline (streaming tables) funcionam por `ALTER TABLE ... ALTER COLUMN ... SET TAGS`.

Decisão: seguir o desenho original em todas as etapas. Nenhum plano B foi necessário, exceto declarar o projeto do Lakebase fora do bundle (ADR 0004). A seção 6 do CLAUDE.md fica desatualizada nos pontos "sem `system.lakeflow`" e "grupos/catálogos não confirmados"; o `docs/status.md` passa a ser a referência.

Consequências: as etapas 4 e 5 podem usar grupos, máscaras, ABAC, metric views e Genie sem adaptação. O risco que sobra é a Free Edition mudar: o probe é um script versionado e pode ser rodado de novo a qualquer momento.

Fontes:
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/
- https://docs.databricks.com/aws/en/oltp/projects/register-uc
- https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m
- https://docs.databricks.com/aws/en/dev-tools/bundles/settings
