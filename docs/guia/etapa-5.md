# Etapa 5 — Semântica e consumo

## Em uma frase

A etapa define cada número da carteira uma única vez, numa metric view, e o entrega a três consumidores: um dashboard, um agente que responde em português (Genie) e um app de consulta por cliente. O teste de aceite prova que todos mostram os mesmos valores da Gold.

## O desenho

```mermaid
flowchart LR
  subgraph gold["Gold (Unity Catalog)"]
    F[fct_carteira_mensal]
    P[parametros_risco]
    C[dim_cliente]
    R[cliente_resumo<br/>1 linha por cliente, CPF já mascarado]
  end
  F & P --> MV[[metric view<br/>carteira_credito]]
  F & P & C --> R
  MV --> D[Dashboard AI/BI]
  MV --> G[Genie Agent]
  R -->|synced table<br/>modo SNAPSHOT| L[(Lakebase<br/>Postgres)]
  L --> A[App<br/>Databricks Apps]
```

O fim do job diário:

```mermaid
flowchart LR
  gi[gold_incremental] --> tq[testes_qualidade]
  tq --> se[semantica<br/>publica metric view e Genie]
  tq --> sa[sincronizar_app<br/>Gold → Lakebase]
```

As duas tarefas novas vêm **depois** dos testes de qualidade. Se uma regra da Gold quebra, o consumidor continua com o dado de ontem, que está certo.

## Os conceitos

### Camada semântica

**O que é.** Um lugar entre as tabelas e os consumidores onde ficam as definições de negócio: o que é "saldo", o que é "over 90", como se calcula a provisão.

**Para que serve.** Sem ela, cada relatório escreve a própria fórmula. Um usa `dias_atraso > 90`, outro usa `>= 90`, e a reunião vira uma discussão sobre qual número está certo. Com ela, a fórmula existe uma vez, e corrigir é mudar uma linha.

**Onde aparece.** `semantic/carteira_credito.yml`.

### Metric view

**O que é.** Um objeto do Unity Catalog que guarda **medidas** (as contas) separadas das **dimensões** (por onde agrupar). Uma view comum já vem agregada: uma view "over 90 por produto" não responde "over 90 por safra". A metric view calcula a medida no agrupamento que a consulta pedir.

**Exemplo.** A mesma medida, em dois cortes:

```sql
SELECT produto, MEASURE(pct_over90) FROM carteira_credito WHERE mes_referencia = '2024-06' GROUP BY ALL;
SELECT safra,   MEASURE(pct_over90) FROM carteira_credito WHERE mes_referencia = '2024-06' GROUP BY ALL;
```

`MEASURE()` diz ao Databricks: "use a fórmula cadastrada". Isso importa muito em percentuais, porque a média dos percentuais de cada produto **não** é o percentual da carteira. A metric view sempre refaz a divisão com os totais do corte pedido. Doc: https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference

### Medida semiaditiva

**O que é.** Uma medida que pode ser somada em algumas dimensões, mas não em outras. Saldo soma entre produtos, mas não entre meses: ele é uma **foto** do fim do mês. Quem deve R$ 100 em maio e R$ 90 em junho deve R$ 90, e não R$ 190.

**Onde aparece.** Em `window: semiadditive: last`, explicado linha a linha mais abaixo. O teste `test_a_query_without_month_uses_the_last_one_instead_of_adding` prova que uma consulta sem mês devolve junho, e não a soma dos seis meses.

### Dashboard AI/BI como código

**O que é.** O painel nativo do Databricks, declarado em `resources/carteira.dashboard.yml`. O único dataset dele é a metric view (`asset_name`), então **não existe fórmula dentro do dashboard**. Ele tem filtros de mês, produto e segmento.

`embed_credentials: false` faz cada pessoa ver o painel com as próprias permissões do Unity Catalog. Doc: https://docs.databricks.com/aws/en/dev-tools/bundles/resources

### Genie Agent

**O que é.** Um agente que recebe uma pergunta em português, escreve o SQL, executa e responde em texto.

**Como ele usa a metric view e as instruções** (`semantic/genie.yml`):

1. **Fonte.** Ele só enxerga a `carteira_credito`. Os `comment` e `synonyms` da metric view ajudam a ligar "inadimplência" a `pct_over90`.
2. **Instruções.** Regras de negócio em texto: se a pergunta não diz o mês, use o último; nunca some saldos de meses diferentes.
3. **Exemplos.** Pares de pergunta e SQL que ensinam o padrão.
4. **Benchmark.** Cinco perguntas com o SQL de referência, diferentes dos exemplos de propósito. Se fossem iguais, o teste só mediria memória.

Doc: https://docs.databricks.com/aws/en/genie/set-up

### Reverse ETL e synced table

**O que é.** O ETL normal leva dados do sistema para o lakehouse. O **reverse ETL** faz a volta: leva um resultado pronto do lakehouse para um banco que atende uma aplicação.

**Por que o app não lê direto da Gold.** São dois tipos de trabalho:

| | Gold (Delta + SQL warehouse) | Lakebase (Postgres) |
|---|---|---|
| Boa em | ler milhões de linhas e agregar | achar **uma** linha pela chave |
| Como acha o cliente 1 | abre arquivos e filtra | vai direto pelo índice da chave primária |
| Custo aqui | ocuparia o único warehouse da conta a cada busca | não usa o warehouse |

**Synced table** é o recurso que faz essa cópia sem código de sincronização. No modo `SNAPSHOT`, ele troca a tabela inteira a cada execução. É o modo certo aqui, porque o fechamento do mês muda quase todas as linhas, e a doc recomenda snapshot quando mais de 10% mudam por ciclo. Doc: https://docs.databricks.com/aws/en/oltp/projects/sync-tables

### Databricks Apps

**O que é.** Hospedagem de aplicações web dentro do workspace. O app (Flask) está em `app/` e é declarado em `resources/consulta.app.yml`. Cada app ganha um **service principal** próprio, uma identidade de máquina, e é com ela que ele entra no Lakebase. Na Free Edition são até 3 apps, e cada um para 24 h depois de iniciado. Doc: https://docs.databricks.com/aws/en/dev-tools/databricks-apps/lakebase

## Como o código funciona

### 1. A metric view, linha a linha

```yaml
version: 1.1
source: "{gold}.fct_carteira_mensal"
```

- `version`: a versão do formato do YAML, e não da nossa definição.
- `source`: a tabela principal, com uma linha por contrato e mês. `{gold}` é trocado por `catalogo.schema` na publicação, para o mesmo arquivo servir a dev e prod.

```yaml
joins:
  - name: safra_dim
    source: "{gold}.dim_safra"
    "on": source.sk_safra = safra_dim.sk_safra
```

- `joins`: traz as dimensões. `source.` é sempre a tabela principal; `safra_dim.` é o apelido dado em `name`.
- `"on"` vai entre aspas porque, em YAML, `on` sem aspas pode ser lido como o valor `true`.

```yaml
fields:
  - name: produto
    expr: produto_dim.nome_produto
    comment: "Crédito pessoal, Consignado, ..."
    synonyms: [modalidade]
```

- `fields`: as dimensões, por onde se filtra e agrupa.
- `comment` e `synonyms`: servem às pessoas e ao Genie.

```yaml
measures:
  - name: saldo_devedor
    expr: SUM(source.saldo_devedor)
    window:
      - {order: data_referencia, range: current, semiadditive: last}
```

- `expr`: a conta.
- `order: data_referencia`: a dimensão de tempo que organiza a medida.
- `range: current`: usa só as linhas da própria data, sem acumular as anteriores.
- `semiadditive: last`: se a consulta não agrupar por data, fica com a **última** em vez de somar.

```yaml
  - name: provisao_estimada
    expr: SUM(source.saldo_devedor * risco.pd * risco.lgd)
```

- A provisão didática: exposição × probabilidade de default × perda dado o default. `pd` e `lgd` vêm do join com `parametros_risco`, pela faixa de atraso.

```yaml
  - name: pct_over90
    expr: 100 * MEASURE(saldo_over90) / NULLIF(MEASURE(saldo_devedor), 0)
```

- Uma medida feita de outras medidas. Se a definição de over 90 mudar, o percentual muda junto.
- `NULLIF(..., 0)` evita a divisão por zero num corte sem saldo.

### 2. `customer_summary`: a tabela que o app lê

Em `src/credit_lakehouse/gold/transforms.py`:

```python
customers = dim_cliente.where(F.col("versao_atual") & ...).select(
    "cliente_id", "nome", mask_document(F.col("cpf_cnpj")).alias("cpf_cnpj_mascarado"), ...
)
position = fact.where(F.col("mes_referencia") == F.lit(month)).join(parametros, ...).groupBy("cliente_id").agg(...)
return customers.join(position, "cliente_id", "full").fillna(0, subset=zeros)...
```

- `versao_atual`: a `dim_cliente` guarda o histórico (SCD tipo 2). O app quer só a versão vigente.
- `mask_document`: o CPF é gravado **já mascarado**. A máscara da etapa 4 vale no Unity Catalog, mas não acompanha a linha até o Postgres. Se a coluna fosse copiada em claro, o app exporia o CPF.
- `join(..., "full")`: mantém quem não tem contrato (aparece com zeros) e também um contrato cujo cliente falte na dimensão. Assim, a soma da tabela é sempre igual à do fato.

### 3. A conexão do app, sem senha guardada

Em `app/consultas.py`:

```python
credencial = WorkspaceClient().postgres.generate_database_credential(endpoint=self.endpoint)
psycopg.connect(user=os.environ["PGUSER"], password=self._senha(),
                options="-c default_transaction_read_only=on", ...)
```

- O Databricks Apps entrega ao processo a identidade do app e os dados do banco (`PGHOST`, `PGUSER`...).
- `generate_database_credential`: troca essa identidade por um token de cerca de uma hora, usado como senha. Nada é gravado no código nem no repositório.
- `default_transaction_read_only=on`: a sessão é somente leitura.
- No banco, a tarefa `sincronizar_app` dá ao app `SELECT` **só** na `cliente_resumo`.
- A busca usa `WHERE cliente_id = %s`, com o valor enviado separado do SQL. É isso que impede injeção de SQL.

## As decisões

Todas estão no [ADR 0011](../adr/0011-camada-semantica-e-consumo.md).

| Decisão | Alternativas | Por quê |
|---|---|---|
| Uma metric view sobre o fato | fórmulas em cada consumidor; uma metric view por produto de dados | uma fórmula só, e dá para cruzar qualquer dimensão |
| Metric view, Genie e synced table publicados pelo job | declarar tudo no bundle | o Genie e a synced table exigem que a tabela já exista, e num ambiente novo a Gold só nasce na primeira execução |
| App lendo o Lakebase | app lendo a Gold pelo warehouse | busca por chave, sem ocupar o único warehouse |
| CPF gravado mascarado | mascarar na tela | o dado em claro nunca sai da Gold |
| `perda_esperada` com 10 casas na `cliente_resumo` | arredondar por cliente | arredondar antes de somar faria o total divergir em centavos |

## O que deu errado e como foi resolvido

1. **Compute bloqueado por dias.** Warehouse, serverless e Lakebase recusavam tudo. O serverless e o warehouse voltaram sozinhos; a causa **não foi confirmada**, porque a mensagem não citava cota. O Lakebase continuou com `disabled: true` e precisou ser reativado à mão. O tempo de suspensão dele (24 h) não pode ser reduzido na Free Edition.
2. **O Genie multiplicou o percentual por 100.** O SQL estava certo (0,89), mas o texto dizia "88,7%". O meu primeiro teste só comparava as linhas da consulta e aprovou a resposta. A correção foi dizer na instrução que a medida já vai de 0 a 100, e fazer `tools/ask_genie.py` conferir também os números e o mês escritos no texto. **Lição: em agente de dados, SQL certo não garante resposta certa.**
3. **Formato do benchmark do Genie.** A API espera uma lista de respostas, e o código mandava uma só. O job falhou em dev. Um teste unitário agora passa a definição pelos tipos reais do SDK.
4. **`CREATE TABLE` recusado no catálogo do Lakebase.** O privilégio não existe nesse tipo de catálogo. Basta `CREATE SCHEMA`: quem cria o schema é dono dele e pode criar a tabela.
5. **Over 90 zerado.** Os quatro números batiam, mas com inadimplência zero a prova era fraca. O relógio simulado foi avançado até junho de 2024, quando já há atrasos longos.
6. **Duas cópias, um relógio.** O CD falhou porque a cópia pessoal e a do CI dividiam o mesmo banco de origem. A pessoal avançou o relógio e guardou os arquivos mensais só para si; a do CI ficou sem o SCR para reconciliar. O teste de qualidade barrou a publicação, que é o papel dele. Agora cada cópia tem o próprio schema no Lakebase. **Lição: ambientes isolados precisam isolar também a origem.**

## Como provar que funciona

**Pronto quando:** dashboard, app e Gold mostram os mesmos números.

`tests/acceptance/test_etapa_5.py` busca os mesmos cinco números em quatro lugares:

1. **Gold**, com a fórmula escrita à mão no teste. É a fonte independente: se o teste usasse a metric view para conferir a metric view, sempre passaria.
2. **Metric view**, a única fonte do dashboard.
3. **Lakebase**, a única fonte do app.
4. **App no ar**, pela API `/api/indicadores`.

Contagens e saldos precisam ser idênticos. O percentual é comparado com 4 casas e a provisão em centavos. O produto `provisao_perda_esperada` arredonda cada grupo antes de somar, então contra ele a tolerância é de meio centavo por grupo.

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance/test_etapa_5.py -m acceptance -s
```

O teste não olha os gráficos: ele prova a fonte do dashboard, e não o desenho na tela.

Evidência: [docs/evidencias/etapa-5.md](../evidencias/etapa-5.md).

## Como explicar numa entrevista

"No fim do projeto eu tinha uma Gold confiável e três consumidores: dashboard, um agente em linguagem natural e um app. O risco era cada um calcular inadimplência do seu jeito. Criei uma metric view no Unity Catalog com cada medida definida uma vez, e o dashboard e o agente só leem dela. O ponto delicado era o saldo, que é semiaditivo: soma entre produtos, mas não entre meses, e isso ficou declarado na própria medida. Para o app, descartei ler a Gold pelo SQL warehouse, porque buscar um cliente por ID é trabalho de banco transacional. Usei uma synced table para o Lakebase, um reverse ETL, com o CPF já mascarado, porque a máscara do Unity Catalog não vai junto para o Postgres. No fim, um teste automatizado compara Gold, metric view, Postgres e a API do app. E aprendi uma coisa testando o agente: ele acertou o SQL e errou a frase, escrevendo 88,7% onde era 0,89%. Passei a testar também o texto."

## Perguntas que podem cair

1. **Metric view ou view comum?** A view comum fixa o agrupamento. A metric view guarda a fórmula e calcula no agrupamento da consulta, o que mantém razões e percentuais corretos em qualquer corte.
2. **O que é uma medida semiaditiva?** A que soma em algumas dimensões e não em outras. Saldo soma entre produtos, não entre meses.
3. **Por que não tirar a média dos percentuais por produto?** Porque os produtos têm tamanhos diferentes. O certo é somar numeradores e denominadores e dividir no fim.
4. **O que é reverse ETL?** Levar dados prontos do lakehouse para um banco operacional que atende aplicações.
5. **Por que snapshot, e não sincronização contínua?** O dado muda uma vez por dia e quase todas as linhas mudam. Contínuo gastaria mais, sem ganho.
6. **Como o app se autentica no banco?** Com o service principal dele, trocado por um token curto. Não há senha guardada.
7. **A máscara do Unity Catalog protege o dado no Postgres?** Não. A política vale para consultas no Unity Catalog; por isso o CPF é gravado mascarado antes da cópia.
8. **Como você testa um agente de dados?** Com perguntas fora dos exemplos, SQL de referência, comparação das linhas e conferência dos números escritos no texto.

## Para fixar (opcional)

1. Acrescente à metric view a medida `ticket_medio` (saldo dividido por contratos), composta com `MEASURE()`, e consulte por segmento.
2. Consulte `saldo_devedor` sem mês e compare com `SELECT sum(saldo_devedor) FROM fct_carteira_mensal`. Explique a diferença.
3. Faça ao Genie uma pergunta que ele não pode responder ("qual é o CPF do cliente 1?") e veja se ele segue a instrução.
