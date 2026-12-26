# 0011. Camada semântica e consumo

Status: aceito (validado em dev em 2026-12-26)

Contexto: dashboard, Genie e app precisam mostrar os mesmos números da Gold. O app lê do Lakebase, onde as máscaras e os filtros do Unity Catalog não valem. Um ambiente novo só tem Gold depois da primeira execução do job, e o `bundle deploy` roda antes dela.

## 1. Onde cada medida é definida

Opções:
- Fórmulas no dashboard, no Genie e no app: simples, mas cada consumidor pode divergir.
- Uma metric view sobre a `fct_carteira_mensal`: fórmula única, filtrável por qualquer dimensão.
- Uma metric view por produto de dados: reaproveita os agregados, mas não permite cruzar safra com segmento.

Decisão: uma metric view, `carteira_credito` (`semantic/carteira_credito.yml`). O dataset do dashboard é a própria metric view, sem SQL. O Genie só enxerga ela.

Saldo é uma posição, não um fluxo: somar janeiro com fevereiro conta a mesma dívida duas vezes. Por isso, toda medida de posição usa `window` com `semiadditive: last`. Limite conhecido: sem mês na consulta, um grupo que não tem mais saldo pode aparecer com o último mês em que teve. As instruções e os exemplos do Genie filtram o mês.

## 2. Quem publica: bundle ou job

| Objeto | Onde | Por quê |
|---|---|---|
| Dashboard | bundle | A API aceita um dataset que ainda não existe |
| App | bundle | Só depende da branch do Lakebase |
| Metric view | tarefa `semantica` | O bundle não tem esse recurso na versão usada; `CREATE OR REPLACE` é idempotente |
| Genie Agent | tarefa `semantica` | A API **recusa** uma tabela inexistente (testado em 2026-12-25: `Failed to fetch tables for the agent`) |
| Synced table | tarefa `sincronizar_app` | A tabela de origem precisa existir na criação |

O bundle tem `genie_agents` e `postgres_synced_tables`, mas com eles o primeiro deploy de prod falharia. Os ids do Genie são derivados do ambiente (`uuid5`), então rodar de novo atualiza o mesmo agente. As duas tarefas vêm depois da `testes_qualidade`: uma Gold com regra quebrada não chega ao consumidor.

A definição do dashboard fica dentro do YAML, e não num `.lvdash.json`, porque o bundle só substitui `${...}` no próprio YAML, e o nome da metric view muda por ambiente.

## 3. App pelo Lakebase, e não pela Gold

- Pelo SQL warehouse: sem cópia, mas gasta o único warehouse da conta em cada busca por ID.
- Pela synced table: busca por chave primária no Postgres. Escolhida. Modo `SNAPSHOT`, porque o fechamento do mês muda todas as linhas, e a doc recomenda snapshot acima de 10% de mudança por ciclo.

## 4. Dados pessoais no app

- O CPF/CNPJ é gravado **já mascarado** na `cliente_resumo`. A máscara do Unity Catalog não acompanha a linha até o Postgres, e um job rodado por alguém do grupo `engenharia` leria o CPF em claro. Uma regra do contrato (`documento_sempre_mascarado`) bloqueia a publicação se isso falhar.
- A renda não vai para a tabela.
- O service principal do app recebe `SELECT` só nessa tabela, e a conexão é somente leitura.
- O app usa a própria identidade e vê todas as agências. Por isso o grupo `analistas`, limitado a duas agências na Gold, **não** recebe acesso ao app.

## 5. Arredondamento

`perda_esperada` da `cliente_resumo` guarda 10 casas (saldo com 2, PD e LGD com 4 cada), então a soma dos clientes é igual à da metric view. O produto `provisao_perda_esperada` arredonda cada grupo em centavos antes de somar: contra ele, a diferença aceita é de meio centavo por grupo.

Consequências:
- Fica fácil: mudar uma fórmula num lugar só; criar um ambiente do zero com um deploy e uma execução.
- Fica difícil: o Genie e a synced table não aparecem no `bundle summary` e não são apagados pelo `bundle destroy`.
- O service principal do CI passa a ter `CREATE SCHEMA` nos catálogos do Lakebase e `CAN MANAGE` no projeto do Lakebase, que a doc exige para ligar um banco a um app (`tools/bootstrap.py`). `CREATE TABLE` no catálogo do Lakebase é recusado (`PRIVILEGE_NOT_APPLICABLE_TO_ENTITY`); basta o `CREATE SCHEMA`, porque quem cria o schema é dono dele.

Confirmado em dev em 2026-12-26: a metric view compila e o `semiadditive: last` devolve só o último mês; o app conecta no Lakebase com a identidade dele; Gold, metric view, Lakebase e app dão os mesmos números (`tests/acceptance/test_etapa_5.py`).

O dashboard e o app foram conferidos na tela, com os mesmos números; o filtro de produto foi testado pelo Marcos.

Fontes (abertas em 2026-12-25):
- https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference
- https://docs.databricks.com/aws/en/uc-semantics/metric-views/feature-availability
- https://docs.databricks.com/aws/en/oltp/projects/sync-tables
- https://docs.databricks.com/aws/en/dev-tools/databricks-apps/lakebase
- https://docs.databricks.com/aws/en/dev-tools/databricks-apps/connect-local
- https://docs.databricks.com/aws/en/dev-tools/bundles/resources
- https://docs.databricks.com/aws/en/genie/set-up
