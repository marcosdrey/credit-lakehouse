---
description: Bônus Azure do credit-lakehouse - target no Azure Databricks com ADLS Gen2, access connector, external location, Key Vault, Azure Monitor e federação OIDC no CI, com orçamento controlado e limpeza no fim.
disable-model-invocation: true
---

# Bônus Azure

**Pronto quando:** o deploy no Azure acontece sem nenhuma credencial guardada (nem no repositório, nem em secrets de longa duração), e os recursos são apagados no fim.

Siga o protocolo da seção 2 do CLAUDE.md. Conceitos: linhas "Bônus Azure" de `.claude/referencia/conceitos.md`. Fonte principal: o study guide da DP-750 no Microsoft Learn e a doc do Azure Databricks.

## 1. Passos do Marcos (antes de tudo)

- Ativar o **Azure for Students** com o e-mail da faculdade (sem cartão). Confira as condições atuais na página oficial antes de pedir.
- Instalar a Azure CLI, se faltar, e fazer `az login`.
- Confirmar a assinatura com `az account show` (você confere o nome, sem imprimir IDs sensíveis no chat).

## 2. Controle de custo (primeiro recurso criado)

- **Alerta de orçamento** na assinatura, com um valor bem abaixo do crédito.
- Tudo num único resource group `rg-credit-lakehouse`, para apagar de uma vez.
- Compute serverless ou o menor possível; nada ligado fora das sessões de trabalho.
- Script `infra/azure/destroy.sh` pronto **antes** de criar o resto.
- Confira na doc se o Azure for Students permite o tier de workspace necessário para Unity Catalog. Se não permitir, pare e explique ao Marcos as alternativas antes de gastar crédito.

## 3. Infraestrutura como código

Em `infra/azure/` (Bicep ou Terraform; escolha e registre no ADR 0009):
- workspace do Azure Databricks;
- conta de armazenamento ADLS Gen2 (namespace hierárquico);
- access connector com managed identity, com permissão na conta de armazenamento;
- Key Vault;
- Log Analytics workspace e configuração de diagnóstico do Databricks enviando logs para ele.

Depois, no Unity Catalog do workspace Azure: storage credential com o access connector, external location e um catálogo `azure_dev` apontando para ela.

## 4. Target `azure` no bundle

- Novo target `azure` no `databricks.yml`, reaproveitando os mesmos recursos (job, pipeline), com as variáveis do novo catálogo.
- O que depende da Free Edition (Lakebase, synced table, app) fica fora deste target ou usa um plano B; registre no ADR.
- Segredos (se algum for necessário) num secret scope apoiado no Key Vault.

## 5. Federação OIDC no CI

- Service principal no Azure Databricks com **política de federação para o GitHub Actions** (doc "provider-github"): o workflow troca o token OIDC do GitHub por um token do Databricks, sem segredo guardado.
- Workflow `deploy-azure.yml`, disparado manualmente (`workflow_dispatch`), com `permissions: id-token: write`.
- Confira que nenhum secret do GitHub com credencial do Azure foi criado.

## 6. Experimento opcional

Se o Lakebase estiver disponível no Azure Databricks com catálogo em external location, teste o Change Data Feed do Lakebase e compare com a extração por `updated_at`. Se não estiver, registre e siga.

## 7. Pronto quando

1. `deploy-azure.yml` roda verde, e o job executa no workspace Azure lendo e escrevendo no ADLS pela external location;
2. um alerta de falha aparece no Log Analytics (force uma falha controlada);
3. `gh secret list` não mostra nenhuma credencial do Azure;
4. **limpeza**: com a confirmação do Marcos, `destroy.sh` apaga o resource group, e `az group list` confirma.

Evidência em `docs/evidencias/bonus-azure.md` (sem IDs de assinatura nem segredos).

## 8. Guia

`docs/guia/bonus-azure.md`, conforme a seção 7 do CLAUDE.md. Pontos que não podem faltar:
- managed identity, access connector, storage credential e external location: como se encadeiam, num diagrama Mermaid;
- Key Vault e secret scope;
- federação OIDC explicada do zero, e por que é melhor que um segredo guardado;
- Azure Monitor e Log Analytics;
- o mapeamento de cada peça para os tópicos do study guide da DP-750.
