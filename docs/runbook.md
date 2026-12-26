# Runbook do credit-lakehouse

Cada entrada: sintoma → onde olhar → causa → correção.

## O job falhou: o que eu faço

O job `credit-lakehouse-daily` manda e-mail de falha para o endereço da variável `alert_email` do bundle.

1. **Onde olhar.** Abra a execução pelo link do e-mail (ou `databricks jobs list-runs --job-id <id> --limit 5`). O grafo mostra a tarefa vermelha. As tarefas depois dela aparecem como `Upstream failed`. Clique na tarefa e leia o erro da **última tentativa**: cada tarefa tem retries (`max_retries`), e a primeira falha às vezes é esperada (veja a entrada do Auto Loader abaixo).
2. **Entenda a causa** pelo nome da tarefa:
   - `ddl`, `simular`: Lakebase (compute escalado a zero demora para acordar, credencial, schema). Entradas do gerador abaixo.
   - `extrair_lakebase`, `ingerir_arquivos`: Bronze. Entradas de extração e Auto Loader abaixo.
   - `pipeline`: abra o update do pipeline `credit-lakehouse-silver-gold` e leia o event log (evento `ERROR`). Entradas do pipeline abaixo.
   - `gold_incremental`: o erro está no log da tarefa. A tarefa refaz só os meses afetados, e a marca d'água em `gold._controle_gold` só anda no fim, então uma falha no meio não perde nada.
   - `testes_qualidade`: o log lista cada regra que falhou (`FALHOU: contrato.regra (n)`). **Não tem retry**: uma regra quebrada não se conserta sozinha. Se a falha for `reconciliacao.nenhuma_diferenca_sem_motivo`, consulte `SELECT * FROM <gold>.reconciliacao WHERE status = 'DIVERGENTE'` e descubra qual regra do gerador explica a diferença.
3. **Corrija** a causa (código num PR, permissão, cota).
4. **Repare a execução** em vez de rodar o job de novo: na interface, **Repair run**; pela CLI, `databricks jobs repair-run <run_id> --rerun-all-failed-tasks --rerun-dependent-tasks`. O reparo roda só as tarefas que falharam e as que dependem delas, com as configurações atuais do job. Parâmetros novos passados no reparo substituem os antigos. Doc: https://docs.databricks.com/aws/en/jobs/repair-job-failures
5. **Confirme que não duplicou.** Toda tarefa é idempotente (MERGE por chave e marca d'água que só anda no fim). A própria tarefa `testes_qualidade` confere a chave única de cada produto (`chave_unica`) e a soma de cada produto contra a `fct_carteira_mensal`. Para conferir à mão: `SELECT contrato_id, mes_referencia, count(*) FROM <gold>.fct_carteira_mensal GROUP BY ALL HAVING count(*) > 1` deve voltar vazio. O teste `tests/acceptance/test_etapa_3.py` prova isso: força uma falha, repara e compara a Gold com um recálculo do zero.
6. Se a Gold de um mês ficou errada por um bug já corrigido, rode só as tarefas da Gold com recálculo total: `databricks jobs run-now <job_id> --json '{"only": ["gold_incremental", "testes_qualidade"], "job_parameters": {"recalcular_tudo": "true"}}'`.

## `testes_qualidade` falha em `reconciliacao.nenhuma_diferenca_sem_motivo`

- **Onde olhar:** `SELECT * FROM <gold>.reconciliacao WHERE status = 'DIVERGENTE'`.
- **Causa:** uma diferença entre a Gold e o `scr_mercado_mensal` que nenhuma regra conhecida explica. As regras conhecidas estão em `reconciliation` (`src/credit_lakehouse/gold/transforms.py`): pagamento feito no fim do mês que ainda não chegou ao core (até 5 dias depois do fechamento), linha do SCR em quarentena e linha do bureau em quarentena.
- **Correção:** se a diferença tem mais de 5 dias, o pagamento atrasado deveria ter chegado. Confira se `silver.pagamentos` tem o pagamento com `mes_reprocessar` preenchido e se `gold._controle_gold` andou. Se o mês não foi refeito, rode o recálculo total (passo 6 acima). Se a diferença for de outra natureza, é um bug: corrija num PR e acrescente a regra (com teste) antes de liberar.

## CI falha em "Set up job" com `Unable to resolve action astral-sh/setup-uv@v10`

- **Onde olhar:** log do passo "Set up job" no GitHub Actions.
- **Causa:** o `setup-uv` não publica tag de versão maior flutuante (`v10`), só versões completas.
- **Correção:** fixar a versão completa (`astral-sh/setup-uv@v10.4.2`). Ver em `gh release list -R astral-sh/setup-uv`.

## Tarefa `ddl` do gerador falha com `InsufficientPrivilege: must be owner of table clientes`

- **Onde olhar:** saída da tarefa `ddl` no job `credit-generator` (ou no log do CD, passo "Run the generator job end to end").
- **Causa:** no Postgres, `CREATE INDEX` exige ser dono da tabela, mesmo com `IF NOT EXISTS`. O schema foi criado por outra identidade (por exemplo, um deploy local do Marcos), e o service principal do CI só tem permissão de escrita (papel `databricks_superuser`), não de dono.
- **Correção:** `generator/lakebase.py` cria cada índice só quando `to_regclass` mostra que ele não existe. Assim o DDL não tenta recriar o que já existe.

## Tarefa `ingerir_arquivos` falha com `Some streams terminated before this command could finish!` e passa no retry

- **Onde olhar:** saída da 1ª tentativa de `ingerir_arquivos` no job `credit-lakehouse-daily`. O log mostra `new column detected; the schema location was updated...` e um `UnknownFieldException` no trace.
- **Causa:** um arquivo mensal chegou com uma coluna nova (por exemplo, `limite_credito_mercado` no `scr_mercado_mensal` a partir de 2024-03). Com `addNewColumns`, o Auto Loader grava o schema novo e para o stream de propósito. O executor de tarefas marca a tentativa como falha.
- **Correção:** nenhuma. É o comportamento esperado: o retry da tarefa (`max_retries: 2`) retoma com o schema novo, e a execução do job termina com sucesso. Se as três tentativas falharem, o problema é outro: leia o erro da última tentativa. Ver ADR 0005.

## Criar Volume falha com `Cannot create 1 Volume(s) in Metastore ... (estimated count: N, limit: 50)`

- **Onde olhar:** setup dos testes de aceite (`Disposable.create`) ou o `bundle deploy`.
- **Causa:** a Free Edition permite no máximo **50 Volumes no metastore inteiro**, somando todos os catálogos da conta, inclusive os de outros projetos. Volumes apagados há pouco ainda podem entrar na contagem estimada por alguns minutos.
- **Correção:** os testes de aceite não criam Volumes: usam subpastas `_tests/<nome>` dentro dos Volumes do bundle. Volumes apagados continuam contando por um tempo, então apagar não libera a vaga na hora. Se o limite for atingido mesmo assim, liste os Volumes (`w.volumes.list` por catálogo e schema) e peça ao dono para apagar os que não usa mais. Nunca apague Volumes de outros projetos sem autorização.

## Pipeline Silver falha com `Graph is not topologically sorted. There is a cycle between ...`

- **Onde olhar:** event log do pipeline (aba do update na interface, ou `w.pipelines.list_pipeline_events`), evento `update_progress` com nível `ERROR`.
- **Causa:** a configuração `credit.bronze_schema` aponta para o mesmo schema em que o pipeline publica a Silver. Então `silver.propostas` lê `bronze.propostas`, que é a própria tabela.
- **Correção:** Bronze e Silver em schemas diferentes. Os testes usam dois schemas descartáveis (`tests/pipeline_copy.py`); o bundle usa `bronze` e `silver` de `resources/catalog.yml`.

## Pipeline Silver falha com `Py4JSecurityException: Method ... is not whitelisted`

- **Onde olhar:** event log do pipeline, exceção do flow citado em `Failed to analyze flow ...`.
- **Causa:** dentro de um pipeline, só uma lista fechada de métodos do py4j pode ser chamada. `spark.catalog.tableExists` não está nela (visto em 2026-12-20).
- **Correção:** não consultar o catálogo no código do pipeline. Para uma fonte que pode não existir ainda, tente ler e capture `AnalysisException` (`bronze_file` em `src/pipelines/silver.py`).

## Pipeline Silver falha no stream de uma tabela Bronze com erro de "update/delete" na fonte

- **Onde olhar:** event log do pipeline, flow de uma tabela do Lakebase (`clientes_validados`, `auto_cdc_*`).
- **Causa:** a tabela Bronze está sem Change Data Feed (por exemplo, recriada à mão), e o pipeline a lê com `readChangeFeed`. Ou o CDF da versão de onde o stream parou já saiu da retenção.
- **Correção:** a extração liga o CDF sozinha na próxima execução (`enable_change_data_feed`). Se o ponto de leitura se perdeu, rode um full refresh das tabelas afetadas (`databricks pipelines start-update <id> --full-refresh-selection <tabela>`). O AUTO CDC reconstrói a Silver a partir da Bronze, mas o histórico da `dim_cliente` passa a começar na versão atual de cada cliente. Ver ADR 0007.

## Tarefa de wheel Python termina verde mesmo quando o código "falhou"

- **Onde olhar:** saída da tarefa (por exemplo, `testes_qualidade` imprimindo `FALHOU: ...` com o status `Succeeded`).
- **Causa:** uma `python_wheel_task` chama a função de entrada (`[project.scripts]`) e **ignora o valor que ela devolve**. Um `return 1` não derruba a tarefa (visto em 2026-12-20).
- **Correção:** para falhar, a função precisa **lançar uma exceção**. `credit_lakehouse.quality.main` lança `QualityCheckError`, e o teste `test_quality_task_raises_when_a_check_fails` garante isso.

## Fato com `sk_cliente = -1` (membro desconhecido) e regra `nenhum_contrato_sem_segmento` falhando

- **Onde olhar:** `SELECT * FROM <gold>.fct_carteira_mensal WHERE sk_cliente = -1` e a `silver.clientes_historico` desses clientes.
- **Causa:** o histórico SCD 2 só começa quando o pipeline vê o cliente pela primeira vez. Se o cliente mudou de cadastro antes da primeira carga, a única versão começa na data da mudança, e os meses anteriores não acham versão vigente.
- **Correção:** a `dim_cliente` estende a **primeira** versão de cada cliente até o `data_cadastro` (`customer_versions` em `src/credit_lakehouse/gold/transforms.py`). A chave substituta continua sendo o hash do início original, então não muda. Se ainda aparecer `-1`, o cliente não está na `clientes_historico` (veja a `clientes_quarentena`).

## Pipeline falha com `CANNOT_CHANGE_DATASET_TYPE` depois de um deploy

- **Onde olhar:** event log do pipeline `credit-lakehouse-silver-gold`, evento `ERROR`: `Cannot change the dataset type of a pipeline table from STREAMING_TABLE to MATERIALIZED_VIEW`.
- **Causa:** o código mudou o tipo de uma tabela que o pipeline já tinha criado. Na etapa 3, a `gold.dim_cliente` deixou de ser streaming table (AUTO CDC) e virou materialized view. Um pipeline novo aceita; um pipeline que já existe, não (visto no CD de 2026-12-20).
- **Correção:** apagar a tabela antiga (`DROP TABLE <catalogo>.<schema>.dim_cliente`, com autorização do Marcos fora dos schemas de teste) e rodar o pipeline de novo: ele recria a tabela com o tipo novo. Em prod, faça isso **antes** de aprovar o deploy da versão que muda o tipo.

## `testes_qualidade` falha com `TABLE_OR_VIEW_NOT_FOUND` num ambiente novo

- **Onde olhar:** saída da tarefa `testes_qualidade` e a saída da `gold_incremental` (`meses_novos: []`, data de corte antes do primeiro fim de mês).
- **Causa:** o ambiente ainda não fechou nenhum mês, então a `gold_incremental` não tinha o que gravar e as tabelas mensais não existiam (visto no CD de 2026-12-20, com a data de corte em 2024-01-05).
- **Correção:** a `gold_incremental` cria todas as suas tabelas logo no início, mesmo vazias. A verificação `nao_vazia` só passa a valer quando a condição `nao_vazia_se` do contrato é verdadeira (existe um mês fechado em `gold._controle_gold`).

## `GRANT ... TO analistas` falha com `PRINCIPAL_DOES_NOT_EXIST`

- **Onde olhar:** `databricks groups list` mostra o grupo, mas `SELECT is_account_group_member('analistas')` devolve `false`.
- **Causa:** o grupo foi criado pela API do **workspace** (`databricks groups create`), que cria um grupo local do workspace. O Unity Catalog só enxerga grupos de **conta**.
- **Correção:** apague o grupo local e rode `tools/bootstrap.py`, que cria o grupo pela API SCIM de conta (`/api/2.0/account/scim/v2/Groups`, pelo host do workspace). Um membro novo leva alguns minutos para aparecer no `is_account_group_member()`.

## Tarefa `governanca` ou `etiquetar_pii` falha ao marcar uma coluna (`SET TAGS`)

- **Onde olhar:** log da tarefa; o erro fala em permissão sobre a tag `pii`.
- **Causa:** a identidade do job (o service principal, no CD) não tem **ASSIGN** na governed tag `pii`. Essa permissão não tem SQL nem API documentada.
- **Correção:** na interface, Catalog → Govern → Governed Tags → `pii` → Permissions → Grant permissions → `credit-lakehouse-ci` com ASSIGN. A propagação leva até 30 s. Depois, repare a execução.

## `dim_cliente` vazia ou faltando agências para quem roda o job

- **Onde olhar:** `SELECT * FROM <governanca>.acesso_agencia WHERE principal = current_user()` com a identidade do job.
- **Causa:** o filtro de linha da `dim_cliente` só mostra as agências mapeadas. A tarefa `governanca` mapeia a identidade do job para `*` em toda execução, mas uma linha individual (`origem` diferente de `codigo`) tem precedência sobre as do grupo e pode restringir a identidade.
- **Correção:** apague as linhas que não são do código (`DELETE FROM <governanca>.acesso_agencia WHERE origem <> 'codigo'`) e rode a tarefa `governanca` de novo. Se a `fct_carteira_mensal` ficou sem clientes num mês, rode o recálculo total da Gold (passo 6 da primeira entrada).

## Um filtro de linha deixa passar todas as linhas

- **Onde olhar:** o corpo da função (`DESCRIBE FUNCTION EXTENDED <governanca>.filtro_agencia`).
- **Causa:** o parâmetro da função tem o mesmo nome de uma coluna da tabela consultada dentro dela. Na subconsulta, o nome sem qualificação aponta para a coluna da tabela, e a condição vira sempre verdadeira.
- **Correção:** dê ao parâmetro um nome que não exista na tabela de mapeamento (no projeto, `agencia_linha`). O teste `tests/unit/test_governance.py` impede a volta do erro.

## Benchmark: a consulta "sem cache" veio do cache (`result_from_cache = true`)

- **Onde olhar:** `docs/evidencias/etapa-4-desempenho.json`, campo `result_from_cache` de cada execução.
- **Causa:** a Statement Execution API abre uma sessão por chamada, então `SET use_cached_result = false` não chega à consulta. O cache de resultados ignora comentários e é consultado depois do *constant folding*, então nem `/* nonce */` nem `AND 123 > 0` mudam a chave do cache.
- **Correção:** um predicado sempre verdadeiro **sobre os dados**, com um literal novo a cada execução (`saldo_devedor > -<n>`), como faz `tools/perf/benchmark.py`.

## Tarefa falha com `UC_RESOURCE_QUOTA_EXCEEDED` (cota de 500 tabelas do metastore)

- **Onde olhar:** log da tarefa (no CD da etapa 4 foi a `governanca`): `Cannot create 1 Table(s) in Metastore ... (estimated count: N, limit: 500)`.
- **Causa:** a Free Edition permite no máximo **500 tabelas no metastore inteiro**, somando todos os catálogos da conta. Os schemas de pipeline contam também as tabelas internas (o Silver mostra 14 e conta 35).
- **Como medir de verdade:** `w.resource_quotas.list_quotas()` devolve valores **em cache**, que podem ficar um dia sem atualizar (visto em 2026-12-21: `list_quotas` mostrava 517, com o último recálculo da véspera). `w.resource_quotas.get_quota("metastore", <metastore_id>, "table-quota")` força o recálculo e mostrou 446 na mesma hora. Use sempre o `get_quota` antes de concluir que a cota continua cheia. Doc: https://docs.databricks.com/api/uc-resource-quotas/v1/get-quota
- **Correção:** apagar tabelas que não se usam mais (sandboxes de teste, projetos antigos), sempre com autorização do dono. Depois, conferir com `get_quota` e repetir a execução (`gh run rerun <id>` no CD).

## Todo o compute responde `Cannot create the resource, please try again later`

- **Onde olhar:** três testes rápidos dão a mesma resposta. O SQL warehouse não sai de `STOPPED`; o Databricks Connect falha com `DENY_NEW_AND_EXISTING_RESOURCES`; o Lakebase responde `The endpoint has been disabled` (visto em 2026-12-25).
- **Causa provável:** cota da Free Edition estourada. A doc diz que o compute fica desligado até o fim do dia e, em casos extremos, até o fim do mês. A mensagem não cita a cota, então a causa não está confirmada.
- **Correção:** esperar. Os dados e as configurações ficam. Não reative o endpoint do Lakebase à força. `bundle validate` e os testes unitários sem Spark continuam funcionando. Doc: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

## `bundle validate -t prod` falha na máquina com `apps do not support a setting a run_as user that is different from the owner`

- **Causa:** em prod o `run_as` é o service principal do CI, e um app só pode rodar como quem faz o deploy.
- **Correção:** nenhuma. O CI valida e publica prod com o próprio service principal. Na máquina, valide só `-t dev`.

## CD falha na reconciliação com milhares de diferenças sem motivo, depois de alguém rodar o job na própria cópia

- **Onde olhar:** log da tarefa `testes_qualidade` (`reconciliacao.nenhuma_diferenca_sem_motivo (5511)`, visto no CD da etapa 5 em 2026-12-26) e os arquivos em `/Volumes/credit_dev/<schema landing>/arquivos`. Se faltam os CSVs de meses que o relógio já fechou, é este caso.
- **Causa:** as cópias de dev dividiam o mesmo schema do Lakebase, e portanto o mesmo relógio simulado. Quem avança o relógio grava os arquivos mensais só no próprio Volume. A outra cópia lê os contratos dos meses novos, mas não tem o SCR para reconciliar.
- **Correção:** copiar os CSVs que faltam de um Volume para o outro (com a mesma seed, o conteúdo é o mesmo) e rodar o job da cópia afetada com `recalcular_tudo=true`. Para não repetir, a cópia pessoal usa o schema `credit_core_local`, e só o CD usa o `credit_core` (`databricks.yml`).
