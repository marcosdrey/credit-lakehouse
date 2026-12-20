# 0010. Governança no Unity Catalog: grupos, máscaras, filtro por agência e ABAC

Status: aceito

Contexto: CPF e renda são dados pessoais (fictícios aqui, mas tratados como reais). Analistas precisam ler a Gold sem ver PII e só das agências deles. Engenharia lê e escreve tudo em dev. O pipeline e o `gold_incremental` precisam ver todas as agências para montar os fatos. Restrições da Free Edition: não há console de conta; grupos criados pela API do workspace são locais e invisíveis para o UC; a permissão ASSIGN de uma governed tag só se dá pela interface.

## Opções

- **Views dinâmicas com `is_account_group_member`.** Simples, mas a tabela base continua aberta para quem tem `SELECT` nela, e cada consumidor precisa saber qual view usar.
- **Máscaras e filtro na própria tabela.** A regra vale para qualquer consulta, de qualquer ferramenta. Em tabela de pipeline, só podem ser declarados na definição do pipeline.
- **ABAC (políticas por tag).** Uma política cobre toda coluna marcada, inclusive tabelas novas. A doc avisa duas coisas: duas máscaras diferentes na mesma coluna para o mesmo usuário fazem a consulta falhar, e um pipeline cujo dono esteja coberto pela política grava os dados **já mascarados**.

## Decisão

- **Grupos de conta** `analistas` e `engenharia`, criados pelo SCIM de conta pelo host do workspace (`tools/bootstrap.py`). Quem roda o bootstrap entra em `engenharia`.
- **GRANT mínimo:**
  - catálogo de dev: `engenharia` tem `ALL PRIVILEGES` e `analistas` tem `USE CATALOG`;
  - catálogo de prod: `engenharia` tem só leitura;
  - schema Gold: `analistas` tem `USE_SCHEMA` e `SELECT`, declarado no bundle (`resources/catalog.yml`);
  - o service principal ganha `MANAGE` no catálogo, porque `ALL PRIVILEGES` não inclui `MANAGE` e as políticas ABAC exigem.
- **Gold `dim_cliente` (o que as pessoas consultam):**
  - máscaras diretas: `mascara_cpf_cnpj` (só os 2 últimos dígitos) e `mascara_renda` (`NULL`), abertas só para `engenharia`;
  - filtro de linha `filtro_agencia` sobre `governanca.acesso_agencia`;
  - as três coisas declaradas no pipeline (`schema` com `MASK` e `row_filter=`).
- **Bronze e Silver:** uma política ABAC por tipo de PII, no schema:
  - `TO account users EXCEPT engenharia, <identidade do job>`;
  - `MATCH COLUMNS has_tag_value('pii', 'cpf' | 'renda')`;
  - nunca na Gold, para não haver duas máscaras na mesma coluna.
- **Tags:** `pii = cpf` e `pii = renda` em toda coluna `cpf_cnpj` e `renda_mensal` das três camadas, só quando o tipo bate com o da função de máscara.
- **Mapeamento de agências** como código, por MERGE em toda execução:
  - `engenharia` tem `*`, `analistas` tem 0001 e 0002, e a identidade do job tem `*`;
  - as linhas de um usuário têm precedência sobre as dos grupos dele;
  - linhas com outra `origem` (as do teste, por exemplo) nunca são tocadas pela tarefa.
- **Quem é o "fora do grupo" no teste:** o service principal do CI. Ele vê todas as agências, mas não está em `engenharia`, então lê o CPF mascarado (o dono da tabela também é mascarado, testado na prática).

Consequências:
- A regra vale em qualquer ferramenta e é recriada por um deploy.
- Para o filtro funcionar, a identidade do job precisa estar no mapeamento.
- Uma tabela nova da Silver só fica coberta pela ABAC depois da tarefa `etiquetar_pii` daquela mesma execução.
- A permissão ASSIGN do service principal na tag `pii` é um passo manual na interface (runbook).
- Não confirmado: se um analista precisa de `EXECUTE` nas funções para consultar. A doc diz que o filtro roda com os direitos de quem o definiu, e o projeto não tem um usuário analista para testar.
- Numa empresa, grupos viriam do IdP (SCIM do Entra ID, por exemplo), a tag e as permissões seriam do console de conta, e o mapeamento de agências viria do RH em vez do repositório.

Fontes:
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/manually-apply
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/policies
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/requirements
- https://docs.databricks.com/aws/en/ldp/unity-catalog
- https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-materialized-view
- https://docs.databricks.com/aws/en/database-objects/tags
- https://docs.databricks.com/aws/en/admin/governed-tags/manage-permissions
- https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference
