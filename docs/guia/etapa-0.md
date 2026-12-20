# Etapa 0 — Fundação

## Em uma frase

A etapa 0 monta o chão em que o projeto inteiro vai pisar. São quatro peças:
- um repositório com CI/CD que leva código do PR até dev e, com aprovação, até prod;
- um banco Postgres gerenciado (Lakebase) fazendo o papel do sistema de crédito do banco;
- um gerador que preenche esse banco com dados fictícios, sempre os mesmos para a mesma seed;
- um teste de tudo o que a Free Edition permite, para as próximas etapas não serem pegas de surpresa.

## O desenho

```mermaid
flowchart LR
    subgraph GitHub
        PR[Pull request] -->|ci.yml| CI[ruff + pytest +<br/>bundle validate]
        CI -->|merge squash| MAIN[main]
        MAIN -->|cd.yml| DEPDEV[bundle deploy -t dev<br/>+ run gerador]
        TAG[tag v*] -->|release.yml| APROV{aprovação do<br/>Marcos}
        APROV --> DEPPROD[bundle deploy -t prod]
    end

    subgraph Databricks Free Edition
        subgraph Job gerador serverless
            DDL[tarefa ddl] --> SIM[tarefa simular]
        end
        subgraph Lakebase projeto credit-core
            BDEV[(branch dev)]
            BPROD[(branch production)]
        end
        UCDEV[catálogo UC<br/>credit_core_dev<br/>somente leitura]
        UCPROD[catálogo UC<br/>credit_core_prod]
    end

    DEPDEV --> DDL
    SIM -->|psycopg + token OAuth| BDEV
    BDEV -. registrado .-> UCDEV
    BPROD -. registrado .-> UCPROD
    DEPPROD -. job roda como<br/>service principal .-> BPROD
```

O gerador escreve seis tabelas do core de crédito (`clientes`, `propostas`, `contratos`, `parcelas`, `pagamentos`, `eventos_cobranca`) e o relógio simulado (`sim_relogio`). Nesta etapa só as quatro primeiras recebem dados; pagamentos e cobrança chegam com as regras 7 a 12, na etapa 1.

```mermaid
erDiagram
    clientes ||--o{ propostas : faz
    propostas ||--o| contratos : "vira (se aprovada)"
    contratos ||--|{ parcelas : "tem uma por mês"
    contratos ||--o{ pagamentos : recebe
    contratos ||--o{ eventos_cobranca : gera
```

## Os conceitos

### Declarative Automation Bundle (o "bundle")

**O que é.** Um jeito de descrever em YAML, dentro do repositório, tudo o que o projeto cria no workspace: jobs, pipelines, schemas, dashboards e apps. O comando `databricks bundle deploy` lê esse YAML e cria ou atualiza os recursos. O nome antigo era Databricks Asset Bundles; a CLI continua `databricks bundle ...`.

**Para que serve.** Infraestrutura como código: o workspace passa a ser uma consequência do repositório. Se a conta da Free Edition for apagada por inatividade, um deploy recria tudo.

**Targets.** Um bundle tem *targets* (alvos), cada um com as próprias variáveis. No projeto, `databricks.yml` tem dois:

| | `dev` | `prod` |
|---|---|---|
| `mode` | `development` | `production` |
| catálogo UC | `credit_dev` | `credit_prod` |
| schemas | `dev_<usuário>_bronze`, ... | `bronze`, `silver`, `gold` |
| branch do Lakebase | `dev` | `production` |
| quem faz deploy | qualquer um (o CD usa o service principal) | só o `release.yml`, como service principal |
| job roda como | quem fez o deploy | `run_as` service principal |

O `mode: development` prefixa nomes com o usuário, pausa agendamentos e marca os recursos com a tag `dev`, para que duas pessoas não pisem uma na outra. O `mode: production` faz o contrário: valida a configuração e recomenda `run_as` com service principal. Doc: https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes

**Por que isso evita o erro do projeto anterior.** Lá, o target `prod` apontava para o mesmo catálogo de `dev`. Aqui, cada target tem a variável `catalog` com um valor diferente (`databricks.yml`, seção `targets`). Os schemas são declarados com `catalog_name: ${var.catalog}` (`resources/catalog.yml`), então não existe caminho no código que escreva em prod a partir de dev.

**Variáveis.** `${var.catalog}`, `${var.lakebase_branch}` etc. são definidas no topo do `databricks.yml` e sobrescritas por target. O job usa essas variáveis para montar o endpoint do Lakebase (`resources/generator.job.yml`). Doc: https://docs.databricks.com/aws/en/dev-tools/bundles/settings

**Artefato wheel.** O bloco `artifacts` manda o bundle rodar `uv build --wheel` antes do deploy. O wheel (o pacote Python instalável) é enviado ao workspace e instalado no ambiente serverless do job por `dependencies: - ../dist/*.whl`. Doc: https://docs.databricks.com/aws/en/dev-tools/bundles/library-dependencies

### Serverless compute e Spark Connect

**O que é.** Na Free Edition não há cluster para ligar: o job pede compute e a Databricks entrega uma máquina já pronta, cobrada (aqui, contada na cota) só enquanto roda. O código PySpark nesse ambiente fala com o Spark por **Spark Connect**, uma API cliente-servidor. Por isso não existe RDD nem `sparkContext`, e o modo ANSI vem ligado, então erros como divisão por zero ou cast inválido falham em vez de virar `NULL`. Doc: https://docs.databricks.com/aws/en/compute/serverless/limitations

**Onde aparece.** O job `gerador` declara `environments` com `environment_version: "4"` e nenhuma configuração de cluster (`resources/generator.job.yml`). O gerador não usa Spark (ele só escreve no Postgres), mas roda no mesmo compute serverless que a Silver e a Gold vão usar.

### Unity Catalog: catálogo, schema e tabela

**O que é.** O Unity Catalog (UC) é o catálogo central de dados da Databricks. Os nomes têm três níveis: `catálogo.schema.tabela`. Por exemplo, `credit_dev.dev_marcos_andrey_2838_bronze.clientes`, que ainda não existe e é criada na etapa 1. Permissões (`GRANT`), linhagem e auditoria são aplicadas nesses objetos. Doc: https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/

**Onde aparece.**
- O `tools/bootstrap.py` cria os catálogos `credit_dev` e `credit_prod` com `CREATE CATALOG IF NOT EXISTS` e dá ao service principal do CI `GRANT ALL PRIVILEGES ON CATALOG`.
- O bundle cria os schemas `bronze`, `silver` e `gold` dentro deles (`resources/catalog.yml`).
- **Volumes** (pastas de arquivos governadas pelo UC) entram na etapa 1, para os CSVs mensais.

**Privilégios e GRANT.** Um privilégio é o que uma identidade pode fazer com um objeto: `USE CATALOG`, `SELECT`, `CREATE SCHEMA`... No bootstrap, o service principal recebe `USE CATALOG, USE SCHEMA, SELECT` no catálogo do Lakebase, que é só leitura. A etapa 4 aprofunda, com grupos e acesso só à Gold.

### Lakebase: projeto, branch e registro no UC

**O que é.** Lakebase é o Postgres gerenciado da Databricks. A doc fala em "Lakebase Autoscaling" para o modelo de projetos. A hierarquia é:
- **projeto** (`credit-core`), a unidade de cobrança e de limite. A Free Edition permite 1;
- **branch** (`production`, `dev`), uma cópia do banco com compute próprio, como uma branch do Git, só que de dados. A `dev` nasceu como cópia da `production`;
- **endpoint** (`primary`), o compute que aceita conexões. Ele escala a zero quando ninguém usa;
- **banco** (`databricks_postgres`) e **papéis** (roles), os usuários do Postgres.

Doc: https://docs.databricks.com/aws/en/oltp/projects/manage-projects

**Por que ele substitui um Postgres externo.** O plano inicial era usar um Postgres de fora, como o Supabase. Só que a Free Edition só libera saída de internet para domínios confiáveis, então um job não alcançaria um banco externo. O Lakebase fica dentro da plataforma, autentica com a mesma identidade da Databricks (sem senha guardada) e pode ser registrado no Unity Catalog. É o que a etapa 1 usa para ler o core pelo Spark.

**Registro no UC.** O bootstrap registra o banco de cada branch como um catálogo **somente leitura**: `credit_core_dev` e `credit_core_prod`. A partir daí, `SELECT count(*) FROM credit_core_dev.credit_core.clientes` funciona no SQL warehouse ou num notebook serverless e devolveu 5000 no teste. Doc: https://docs.databricks.com/aws/en/oltp/projects/register-uc

### Service principal e OAuth M2M

**O que é um service principal.** Uma identidade para máquinas, não para pessoas: um "usuário" que não faz login no navegador. O do projeto se chama `credit-lakehouse-ci`. Ele tem um *application id* (`b07eadda-...`), que não é segredo, e pode ter **segredos OAuth**.

**O que é OAuth M2M.** M2M quer dizer *machine-to-machine*. O CI apresenta o client id e o client secret ao servidor de autorização da Databricks e recebe um **token de acesso de curta duração** (cerca de uma hora). Esse token autoriza as chamadas da CLI. O segredo em si não vai em nenhuma chamada da API. Doc: https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m

**Por que não usar token pessoal (PAT).** Com um PAT, o CI age como o Marcos, com tudo o que ele pode fazer, e para de funcionar se a conta dele mudar. Com um service principal:
- as permissões são só as necessárias;
- tudo o que o CI faz aparece no log como `credit-lakehouse-ci`;
- revogar é apagar um segredo, sem trocar a senha de ninguém.

**Scopes do segredo.** Um *scope* limita quais famílias de API um segredo pode chamar, por exemplo `jobs` ou `unity-catalog`. É uma segunda camada além das permissões do service principal: mesmo que alguém roube o segredo, só consegue usar as APIs dos scopes marcados. O segredo do CI tem `workspace`, `files`, `jobs`, `pipelines`, `unity-catalog`, `identity`, `postgres`, `sql`, `dashboards` e `apps`, e não tem os de alto privilégio (`access-management`, `authentication`). Doc: https://docs.databricks.com/api/workspace/scopes

Na prática, a CLI lê três variáveis de ambiente: `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` e `DATABRICKS_CLIENT_SECRET`. Os workflows tiram os valores dos secrets do GitHub (`.github/workflows/*.yml`, bloco `env`).

**E a federação OIDC?** Seria ainda melhor, porque não guarda segredo nenhum: o GitHub prova a identidade do workflow com um token assinado. Mas a política de federação precisa do console de conta, que a Free Edition não tem. Fica para o bônus Azure. Detalhes no [ADR 0003](../adr/0003-autenticacao-do-ci-e-promocao.md).

### Idempotência e determinismo

**Idempotência:** fazer a mesma operação duas vezes deixa o mesmo resultado que fazer uma vez. **Determinismo:** a mesma entrada sempre produz a mesma saída. O gerador precisa das duas propriedades:
- sem determinismo, os testes não conseguem conferir "números conhecidos";
- sem idempotência, reparar uma execução que falhou duplicaria dados.

Doc do conceito em jobs: https://docs.databricks.com/aws/en/jobs/repair-job-failures. O próximo bloco mostra como o código garante as duas.

## Como o código funciona

### 1. Aleatoriedade que não depende da ordem (`generator/rng.py:17-26`)

```python
def make_rng(
    seed: int, stream: str, day: date | None = None, key: int | str | None = None
) -> random.Random:
    parts = [str(seed), stream]
    if day is not None:
        parts.append(day.isoformat())
    if key is not None:
        parts.append(str(key))
    return random.Random("|".join(parts))
```

- **`parts = [str(seed), stream]`**: começa a "identidade" do sorteio pela seed base (42) e pelo nome do que está sendo sorteado, por exemplo `"proposta"`.
- **`day` e `key`**: acrescentam a data simulada e uma chave, como o número da proposta no dia.
- **`random.Random("42|proposta|2024-01-05|3")`**: cria um gerador novo, semeado por esse texto. Quando a seed é uma `str`, o Python a transforma em número com SHA-512, que dá o mesmo resultado em qualquer máquina e processo. A função `hash()` do Python não serve aqui, porque muda a cada processo.

O efeito é que a 3ª proposta de 05/01/2024 é sempre a mesma, tenha o programa sorteado antes 10 coisas ou 10 mil. É isso que o domínio pede ("a aleatoriedade de cada dia deriva da seed base mais a data simulada, e não da ordem das chamadas"). O teste `test_day_does_not_depend_on_call_order` (`tests/unit/test_determinism.py`) simula o dia 5 sozinho, depois simula os dias 0 a 4 e o dia 5 de novo, e confere que o resultado é idêntico.

Em `generator/simulate.py:189-193` o uso fica assim:

```python
count_rng = make_rng(config.seed, "n_propostas", day)
n_proposals = poisson(count_rng, config.proposals_per_day)

for seq in range(1, n_proposals + 1):
    rng = make_rng(config.seed, "proposta", day, seq)
```

- A **quantidade** de propostas do dia vem de uma distribuição de Poisson com média 22, cerca de 8 mil por ano, como o domínio pede.
- Cada **proposta** tem o próprio gerador, e o `proposta_id` (`P20240105-0003`) também é derivado da data e da sequência (`simulate.py:209`). Por isso o id é estável entre execuções, e é ele que faz o `ON CONFLICT` da gravação funcionar.

### 2. Tabela Price e aprovação (`generator/rules.py:185-243`)

A **Tabela Price** (sistema francês de amortização) tem parcelas iguais. A fórmula é:

`PMT = PV · i / (1 − (1 + i)^(−n))`

**Exemplo numérico** (é o primeiro caso de `tests/unit/test_price.py`): R$ 10.000 a 2% ao mês em 12 meses.
- (1,02)^12 = 1,268242, então (1,02)^(−12) = 0,788493
- 1 − 0,788493 = 0,211507
- 10.000 × 0,02 = 200 → 200 / 0,211507 = **945,60**

Primeira linha do cronograma: juros = 10.000 × 2% = 200,00; amortização = 945,60 − 200,00 = 745,60; saldo = 9.254,40. Os juros caem mês a mês, porque incidem sobre um saldo menor, e a amortização sobe na mesma medida.

```python
def price_installment(principal: Decimal, rate: Decimal, term: int) -> Decimal:
    if term <= 0:
        raise ValueError("term must be positive")
    if rate == 0:
        return money(principal / term)
    factor = (Decimal(1) + rate) ** (-term)
    return money(principal * rate / (Decimal(1) - factor))
```

- **`Decimal`** em vez de `float`: dinheiro não pode ter erro binário. Com `float`, 0,1 + 0,2 dá 0,30000000000000004.
- **`rate == 0`**: com taxa zero a fórmula dividiria por zero; nesse caso a parcela é só o valor dividido pelo prazo.
- **`money(...)`** arredonda para centavos com `ROUND_HALF_UP`, a regra usual para moeda.

Em `price_schedule`, a **última parcela absorve o resíduo** dos arredondamentos, para o saldo terminar exatamente em 0,00. O teste `test_schedule_pays_off_the_principal` confere isso.

A **aprovação** (regra 5):

```python
if score < product.min_score:
    return REFUSAL_SCORE
if installment > monthly_income * MAX_INCOME_COMMITMENT:
    return REFUSAL_INCOME
return None
```

- Usa `<` e `>`, não `<=` e `>=`: **exatamente** 30% da renda é aprovado, e score **igual** ao mínimo também. Os testes de borda `test_approval_at_exactly_30_percent_is_approved` e `test_score_equal_to_minimum_is_approved` travam essa decisão.
- A comparação usa o valor sem arredondar, então 30,001% é recusado.

As outras regras ficam no mesmo arquivo:
- **Regra 4**: taxa = base + spread × (900 − score)/600, de modo que o score 900 paga a taxa base e o 300 paga base + spread máximo.
- **Regra 2**: score = 450 + 110 · ln(renda/1500) + ruído − 4 × dias de atraso, limitado entre 300 e 900.
- **Regra 1**: renda com distribuição lognormal. Muita gente perto da mediana de R$ 3 mil e uma cauda longa de rendas altas; o teste `test_income_is_skewed` confere que a média fica acima da mediana.

### 3. Gravação idempotente com relógio simulado (`generator/lakebase.py:279-305`)

```python
def run(conn, schema, config, n_days):
    clock = read_clock(conn, schema)
    if clock is None:
        initialize(conn, schema, config)
        clock = read_clock(conn, schema)
    seed, start, last = clock
    if seed != config.seed or start != config.start_date:
        raise ValueError(...)
    customers = read_customers(conn, schema)
    for _ in range(n_days):
        day = last + timedelta(days=1)
        batch = simulate_day(config, day, customers)
        with conn.transaction():
            write_batch(conn, schema, batch)
            _save_clock(conn, schema, config, day)
        last = day
```

- **`read_clock`** lê a única linha de `sim_relogio` (`id = 1`). Se não existe, é a primeira execução: `initialize` grava os 5.000 clientes e põe o relógio no dia anterior ao início (31/12/2023).
- **A conferência da seed** impede misturar duas simulações no mesmo schema.
- **`with conn.transaction()`**: as linhas do dia e o avanço do relógio vão juntos, numa transação só. Se o job morrer no meio do dia, o Postgres desfaz tudo e o relógio não anda, então a próxima execução refaz o mesmo dia do zero.
- **`write_batch`** usa `INSERT ... ON CONFLICT (chave) DO UPDATE` (`lakebase.py:197`). Se por algum motivo o mesmo dia for gravado de novo, as linhas são atualizadas com valores idênticos, em vez de duplicadas.
- **`updated_at` usa o horário simulado** (`simulate.py`, função `sim_timestamp`), não o relógio real. Isso mantém os dados 100% determinísticos e dá à etapa 1 uma marca d'água confiável para a extração incremental.

A conexão (`lakebase.py:144-160`) segue a doc de autenticação do Lakebase:

```python
w = WorkspaceClient()
host = w.postgres.get_endpoint(name=endpoint).status.hosts.host
credential = w.postgres.generate_database_credential(endpoint=endpoint)
user = w.current_user.me().user_name
return psycopg.connect(host=host, ..., user=user, password=credential.token, sslmode="require", ...)
```

- **`WorkspaceClient()`** descobre sozinho quem está rodando: o Marcos (perfil da CLI) na máquina, ou a identidade do job no serverless.
- **`generate_database_credential`** gera um token OAuth de uma hora, que vale como senha do Postgres. Nenhuma senha fica guardada. Doc: https://docs.databricks.com/aws/en/oltp/projects/authentication
- **O usuário do Postgres** é o e-mail, para pessoas, ou o application id, para service principals. O bootstrap cria o papel do service principal nas duas branches.

## As decisões

| Decisão | Alternativas | Escolha e motivo | ADR |
|---|---|---|---|
| Ferramentas Python | pip, Poetry; flake8 + black | `uv` (lockfile, rápido, citado na doc de bundles) e `ruff` (lint e formatação numa ferramenta) | [0001](../adr/0001-projeto-python-e-convencoes.md) |
| O que a Free Edition permite | supor pela página de limites | testar cada recurso com script versionado | [0002](../adr/0002-recursos-da-free-edition.md) |
| Autenticação do CI | PAT; OIDC | service principal + OAuth M2M (OIDC precisa de console de conta) | [0003](../adr/0003-autenticacao-do-ci-e-promocao.md) |
| dev × prod no Lakebase | schemas ou bancos separados | uma branch por ambiente (compute e dados isolados) | [0004](../adr/0004-lakebase-dev-prod.md) |
| Onde criar projeto e catálogos | bundle; interface | script idempotente `tools/bootstrap.py`: o projeto é único por conta e compartilhado entre targets | [0004](../adr/0004-lakebase-dev-prod.md) |
| `updated_at` | relógio real (`now()`) | horário simulado: determinístico e serve de marca d'água | este guia |

## O que deu errado e como foi resolvido

- **CLI antiga.** A v0.298 instalada não conhecia `postgres_catalogs` no bundle. O Marcos atualizou para a 1.32 (`winget upgrade`), e o `databricks.yml` agora exige `databricks_cli_version: ">= 1.30.0"`.
- **O modo development recusa recursos compartilhados.** A primeira versão declarava os catálogos `credit_dev` e `credit_core_dev` no bundle, com um caminho compartilhado. A CLI recusou: *"root_path must start with '~/' or contain the current username"*. Isso levou à divisão do ADR 0004: o que é único vai para o bootstrap, e o que é de cada deploy fica no bundle.
- **Duas falhas no primeiro teste da Free Edition**, ambas do script, não da plataforma:
  - a política ABAC não achou a tag recém-criada (*"Unknown tag policy key"*). Esperar 30 s pela propagação resolveu;
  - o Genie Agent exige que o id da instrução tenha 32 caracteres hexadecimais. Trocamos `"1"` por `uuid4().hex`.
- **Escala do valor solicitado.** O valor arredondado para centenas saía como `Decimal('3400')`, e o Postgres devolve `3400.00`. O hash em memória não batia com o do banco. Passar o valor por `money()` resolveu, e o teste de aceite agora compara os dois hashes.
- **A tela do segredo exigia scope.** A doc diz que um segredo sem scope acessa todas as APIs, mas a interface deste workspace obriga a escolher pelo menos um. Escolhemos a lista mínima que cobre o projeto (ADR 0003). Lição: a doc e a interface podem divergir; vale olhar a tela antes de responder.
- **Action sem tag de versão maior.** O primeiro CI nem começou: `astral-sh/setup-uv@v10` não existe, porque o projeto só publica versões completas. Fixamos `v10.4.2`.
- **`must be owner of table clientes` no primeiro CD.** O deploy em dev funcionou, mas a tarefa `ddl` falhou. O schema `credit_core` da branch dev tinha sido criado num deploy local, com o Marcos como dono das tabelas. No Postgres, `CREATE INDEX IF NOT EXISTS` exige ser dono da tabela mesmo quando o índice já existe. O service principal tinha permissão de escrita (pelo papel `databricks_superuser`), mas não de dono. A correção (PR #2) foi criar cada índice só quando `to_regclass` mostra que ele não existe. Registrado em `docs/runbook.md`.
- **Limite de 512 MB por branch** do Lakebase, descoberto ao criar o projeto. Hoje o volume é de cerca de 30 MB por ano simulado; registrado no ADR 0002.

## Como provar que funciona

O "Pronto quando" é: **um PR com CI verde faz deploy em dev, e a mesma seed gera os mesmos números.**

`tests/acceptance/test_etapa_0.py` prova as duas partes:
1. `test_same_seed_generates_same_numbers` roda **o job publicado** duas vezes, com seed 42 e 5 dias, em dois schemas descartáveis (`tmp_accept_..._a` e `_b`). Depois compara a contagem e o SHA-256 de cada tabela. No fim apaga os schemas.
2. `test_database_matches_in_memory_simulation` confere que o hash do banco é igual ao da simulação pura em memória.
3. `test_last_dev_deploy_came_from_cd_after_green_ci` confere com `gh run list` três coisas: a última execução do `cd.yml` na `main` deu certo; ela corresponde ao commit do último PR mergeado; e o CI desse PR ficou verde.

Para rodar:

```powershell
$env:DATABRICKS_CONFIG_PROFILE="credit-lakehouse"; uv run pytest tests/acceptance -m acceptance -s
```

A saída guardada está em [`docs/evidencias/etapa-0.md`](../evidencias/etapa-0.md).

## Como explicar numa entrevista

> "Eu precisava de um sistema de origem realista para um lakehouse de crédito, a custo zero. Um Postgres externo não funcionava, porque a Free Edition da Databricks bloqueia saída de internet. Então usei o Lakebase, o Postgres gerenciado da própria Databricks, e escrevi um gerador em Python que simula um core de crédito: perfil e renda do cliente, score, produtos, taxa por risco, aprovação com limite de 30% da renda e Tabela Price.
>
> O ponto central é o determinismo. Cada sorteio é semeado pela seed, pela data simulada e pelo nome do que está sendo sorteado, então o resultado não depende da ordem do código. Isso me deixa testar com números conhecidos. A gravação é idempotente: cada dia simulado é uma transação, com upsert pela chave e o relógio avançando junto, então reparar uma execução não duplica nada.
>
> Tudo é entregue por um bundle, com dev e prod em catálogos e branches do Lakebase separados. O CI roda num service principal com OAuth M2M, nunca com token pessoal, e prod só recebe uma versão marcada, com a minha aprovação no GitHub.
>
> Uma alternativa que descartei foi declarar o projeto do Lakebase no bundle. A Free Edition permite um projeto só, compartilhado por dev e prod, e com o state separado por target um `destroy` em dev apagaria o banco de prod. Por isso essa infraestrutura única ficou num script idempotente."

## Perguntas que podem cair

1. **Qual a diferença entre `mode: development` e `mode: production` num bundle?**
   Development prefixa nomes com o usuário, pausa agendamentos e permite várias execuções ao mesmo tempo, para isolar desenvolvedores. Production valida a configuração e recomenda `run_as` com service principal e um caminho único de deploy.

2. **Por que service principal e não token pessoal no CI?**
   Menor privilégio, auditoria separada e revogação simples. O token pessoal amarra o CI a uma pessoa e a todas as permissões dela.

3. **O que é OAuth M2M?**
   A máquina troca client id e secret por um token de acesso de curta duração. O segredo não circula a cada chamada, e o token expira em cerca de uma hora.

4. **Como você garante que a mesma seed gera os mesmos dados?**
   Cada sorteio usa um `random.Random` semeado por "seed|nome|data|chave", então não há estado compartilhado entre sorteios. Os ids também são derivados da data. Um teste compara hashes SHA-256 de duas execuções no banco real.

5. **E se o job cair no meio de um dia simulado?**
   O dia e o avanço do relógio estão na mesma transação. O Postgres desfaz tudo, o relógio fica parado e a próxima execução refaz o dia. O upsert por chave garante que nada duplica.

6. **Por que `Decimal` e não `float` para dinheiro?**
   O `float` é binário e não representa 0,1 exatamente; somas acumulam erro. O `Decimal` faz aritmética decimal exata e permite arredondar para centavos com `ROUND_HALF_UP`.

7. **O que é uma branch no Lakebase e por que uma por ambiente?**
   É uma cópia do banco com compute próprio, criada a partir de outra branch, como uma branch do Git só que de dados. Uma por ambiente isola compute e dados de dev e prod dentro do único projeto da Free Edition.

8. **Como o Spark vai ler o Postgres na etapa 1?**
   Pelo catálogo `credit_core_dev`, que registra o banco da branch `dev` no Unity Catalog como somente leitura. O Spark consulta `credit_core_dev.credit_core.contratos` como qualquer tabela do UC.

## Para fixar (opcional)

1. Calcule à mão a parcela de R$ 5.000 a 3% ao mês em 6 meses e confira com `uv run python -c "from decimal import Decimal as D; from generator.rules import price_installment as p; print(p(D('5000'), D('0.03'), 6))"`.
2. Mude a seed para 7 em `tests/unit/test_determinism.py::test_known_numbers_for_seed_42` e veja qual asserção quebra e por quê.
3. Rode o gerador num schema seu (`tmp_estudo`) com `--days 3`, rode de novo com `--days 1` e confira que o relógio continuou em vez de repetir: `uv run credit-generator simulate --endpoint projects/credit-core/branches/dev/endpoints/primary --schema tmp_estudo --days 3`. Depois apague com o comando `drop`.
