# Catálogo de conceitos do credit-lakehouse

Nível: **O** = obrigatório (as vagas e a DP-750 cobram), **A** = avançado (separa um especialista).
Etapa: o número da etapa em que o conceito entra. Bônus: Azure, IA ou Operação.

Ao começar uma etapa, filtre as linhas dela: cada conceito precisa aparecer no código e ser explicado no guia da etapa.
Confira cada link antes de citar; a documentação muda. Onde não há página oficial da Databricks, a linha diz isso.

## Plataforma, compute e governança

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Serverless compute e Spark Connect (sem RDD, modo ANSI) | O | 0 | Todo o código roda em serverless | https://docs.databricks.com/aws/en/compute/serverless/limitations |
| Unity Catalog: catálogo, schema, volume, tabela gerenciada | O | 0 | Ambientes dev e prod, schemas por camada | https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/ |
| Privilégios e GRANT | O | 0 e 4 | Leitura só na Gold para o grupo de análise | https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/ |
| Row filters e column masks | O | 4 | Filtro por agência; máscara de CPF e renda | https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/ |
| ABAC com governed tags | A | 4 | Tag de PII aplicando máscara em todas as tabelas | https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/ |
| Linhagem e comentários para descoberta | O | 2 | Toda tabela e coluna da Gold documentada | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Lakebase: projeto, branch e registro no UC | A | 0 | Core de crédito | https://docs.databricks.com/aws/en/oltp/projects · https://docs.databricks.com/aws/en/oltp/projects/register-uc |

## Delta Lake

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Transações ACID e log de transações | O | 1 | Bronze e Silver | https://docs.databricks.com/aws/en/delta/ |
| Schema enforcement e evolution | O | 1 | Coluna nova no arquivo de SCR | https://docs.databricks.com/aws/en/data-engineering/schema-evolution |
| MERGE (upsert) | O | 1 | Extração incremental; pagamento que chega depois do fechamento | https://docs.databricks.com/aws/en/delta/merge |
| Time travel e histórico da tabela | O | 2 | Comparar a carteira antes e depois de um reprocessamento | https://docs.databricks.com/aws/en/tables/history |
| Change Data Feed do Delta | A | 2 | Propagar mudanças da Silver para a Gold | https://docs.databricks.com/aws/en/tables/table-properties |
| OPTIMIZE, VACUUM e predictive optimization | O | 4 | Manutenção da Gold | https://docs.databricks.com/aws/en/delta/optimize |
| Liquid clustering no lugar de partição e ZORDER | O | 4 | `fct_carteira_mensal` por mês e produto | https://docs.databricks.com/aws/en/tables/clustering · https://docs.databricks.com/aws/en/tables/partitions |
| Deletion vectors | A | 4 | Atualizações frequentes na Silver | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |

## PySpark e desempenho

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| DataFrame API e funções nativas no lugar de UDF | O | 1 | Todas as transformações | https://spark.apache.org/docs/latest/api/python/index.html |
| Window functions (rank, lag, soma acumulada) | O | 2 | Dias de atraso, curva de safra, última versão do cadastro | https://spark.apache.org/docs/latest/api/python/index.html |
| Joins: broadcast, sort-merge, stream-static | O | 2 | Fatos com dimensões | https://docs.databricks.com/aws/en/transform/join |
| AQE e tratamento de skew | A | 4 | Poucos clientes PJ com muitos contratos | https://docs.databricks.com/aws/en/optimizations/aqe |
| Shuffle, spill e leitura do Spark UI e do query profile | A | 4 | Diagnóstico da consulta mais lenta | https://docs.databricks.com/aws/en/optimizations/spark-ui-guide/long-spark-stage-page |
| Range join | A | 4 | Ligar pagamento ao período de vigência do contrato | https://docs.databricks.com/aws/en/optimizations/range-join |
| Idempotência e determinismo | O | 0 | Seed fixa; reparo de execução sem duplicar dados | https://docs.databricks.com/aws/en/jobs/repair-job-failures |

## Ingestão

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Volume do UC como landing zone | O | 1 | Arquivos mensais | https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/ |
| Auto Loader: schemaLocation, checkpoint, schema hints | O | 1 | `bureau_mensal` e `scr_mercado_mensal` | https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema |
| Rescued data e quarentena | O | 1 | Datas inválidas e colunas inesperadas | https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/observability |
| Structured Streaming com trigger availableNow | O | 1 | Ingestão incremental agendada | https://docs.databricks.com/gcp/en/structured-streaming/delta-lake |
| Extração incremental por marca d'água (`updated_at`) | O | 1 | Leitura do Lakebase | Padrão de mercado; sem página única na doc oficial |
| Federação de consulta e catálogo do Lakebase | A | 1 | Ler o Postgres pelo Unity Catalog | https://docs.databricks.com/aws/en/oltp/projects/register-uc · https://docs.databricks.com/aws/en/query-federation/postgresql |
| Lakebase Change Data Feed | A | Bônus Azure | Experimento, se disponível | https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf |

## Transformação e modelagem

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Lakeflow pipeline: streaming tables × materialized views | O | 2 | Silver e Gold | https://docs.databricks.com/aws/en/ldp/best-practices/ |
| Expectations (avisar, descartar, falhar) | O | 2 | Regras de qualidade da Silver | https://docs.databricks.com/aws/en/ldp/best-practices/ |
| AUTO CDC: SCD tipo 1 e tipo 2 | O | 2 | `dim_cliente` | https://docs.databricks.com/aws/en/ldp/cdc |
| Dados fora de ordem (`sequence_by`) | A | 2 | Mudanças cadastrais que chegam atrasadas | https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes |
| Teste unitário de pipeline | A | 2 | Testar o SCD2 com dados conhecidos | https://docs.databricks.com/aws/en/ldp/unit-testing |
| Kimball: grão, fato, dimensão, chave substituta | O | 3 | Gold em estrela | Sem página da Databricks; referência clássica: *The Data Warehouse Toolkit* (Kimball) |
| Dimensão conformada e reconciliação entre fontes | O | 3 | Saldo do core × arquivo de SCR | Sem página da Databricks |
| Produtos de dados e contratos de dados | A | 3 | Os 3 produtos da Gold | Sem página da Databricks confirmada |

## Orquestração e operação

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Lakeflow Jobs: tarefas, dependências, parâmetros | O | 3 | O job único | https://docs.databricks.com/aws/en/jobs/ |
| Retries, timeout e tarefas condicionais | O | 3 | Política de cada tarefa | https://docs.databricks.com/aws/en/jobs/control-flow |
| Notificações e reparo de execução | O | 3 | Alerta de falha e runbook | https://docs.databricks.com/aws/en/jobs/repair-job-failures |
| Event log do pipeline | A | Bônus Operação | Painel de observabilidade | https://docs.databricks.com/aws/en/ldp/best-practices/ |
| Data profiling e anomaly detection | A | Bônus Operação | Perfil da `fct_carteira_mensal` | https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-quality-monitoring/data-profiling/ |
| System tables de custo e de jobs | A | Bônus Operação | Custo por execução, se disponível na Free Edition | https://docs.databricks.com/aws/en/admin/system-tables/jobs |

## Engenharia de software

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Git: branch, PR, conflito, rebase | O | 0 | Todo o fluxo | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Testes unitários, de integração, de qualidade e de aceite | O | 0 a 3 | `tests/` | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Databricks Connect com serverless nos testes | O | 0 | Testes que precisam de Spark | https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/testing |
| Declarative Automation Bundles: targets, variáveis, modos de deploy | O | 0 | `databricks.yml` | https://docs.databricks.com/aws/en/dev-tools/bundles/settings |
| GitHub Actions: CI e CD separados, environment com aprovação | O | 0 | `.github/workflows` | https://docs.databricks.com/aws/en/dev-tools/ci-cd/github |
| Service principal com OAuth; federação OIDC | A | 0 e Bônus Azure | Autenticação do CI | https://docs.databricks.com/aws/en/dev-tools/auth/env-vars · https://docs.databricks.com/aws/en/dev-tools/auth/provider-github |
| ADR e documentação viva | O | 0 | `docs/adr` e guias | Sem página da Databricks |

## Semântica, BI e serving

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| Metric views (camada semântica) | A | 5 | Inadimplência, saldo e provisão definidos uma vez | https://docs.databricks.com/aws/en/uc-semantics/metric-views |
| Dashboard AI/BI | O | 5 | Painel da carteira | https://docs.databricks.com/aws/en/dashboards/concepts |
| Genie Agents e instruções | A | 5 | Perguntas em linguagem natural sobre a carteira | https://docs.databricks.com/aws/en/dashboards/genie-spaces |
| Synced tables (reverse ETL para o Lakebase) | A | 5 | Tabela servida ao app | https://docs.databricks.com/aws/en/oltp/projects/sync-tables |
| Databricks Apps com Lakebase | A | 5 | App de consulta de cliente | https://docs.databricks.com/aws/en/oltp/projects/databricks-apps |
| Power BI sobre metric views | A | 5 (opcional) | Opcional | https://docs.databricks.com/gcp/en/uc-semantics/metric-views/bi-tools |

## IA aplicada (Bônus IA)

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| AI Functions (ai_classify, ai_extract) | A | Bônus IA | Classificar anotações de cobrança | https://docs.databricks.com/aws/en/large-language-models/ai-functions |
| Databricks AI Search e RAG | A | Bônus IA | Agente sobre a Resolução CMN 4.966 | Procure a página atual de Databricks AI Search em docs.databricks.com |
| MLflow Tracing e avaliação | A | Bônus IA | Teste do agente com 30 perguntas | Procure a página atual de MLflow Tracing em docs.databricks.com |

## Azure (Bônus Azure)

| Conceito | Nível | Etapa | Onde aparece no projeto | Doc oficial |
|---|---|---|---|---|
| ADLS Gen2, access connector e managed identity | O | Bônus Azure | Storage do workspace Azure | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Storage credential e external location | O | Bônus Azure | Catálogo em storage próprio | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Segredos com Azure Key Vault | O | Bônus Azure | Nenhuma credencial no código | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Logs no Azure Monitor e Log Analytics | O | Bônus Azure | Alerta de falha do job | https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750 |
| Federação OIDC do GitHub para service principal | A | Bônus Azure | Deploy sem segredo guardado | https://docs.databricks.com/aws/en/dev-tools/auth/provider-github |

O gerador usa Python puro com Faker. O dbldatagen (Databricks Labs) fica como opção se o volume crescer; projetos da Labs não têm suporte oficial da Databricks.
