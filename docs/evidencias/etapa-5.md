# Evidência da etapa 5 — Semântica e consumo

**Pronto quando:** dashboard, app e Gold mostram os mesmos números.

Ambiente: cópia pessoal de dev, relógio simulado em 2024-06-30, execução de 2026-12-26.

## Os números lado a lado (2024-06)

Saída de `tests/acceptance/test_etapa_5.py` (5 passaram, 0 falharam):

| Medida | Gold (fórmula no teste) | Metric view (dashboard e Genie) | Lakebase (synced table) | App (`/api/indicadores`) |
|---|---|---|---|---|
| Contratos com saldo | 1.867 | 1.867 | 1.867 | 1.867 |
| Saldo devedor (R$) | 82.794.577,68 | 82.794.577,68 | 82.794.577,68 | 82.794.577,68 |
| Saldo over 90 (R$) | 569.502,13 | 569.502,13 | 569.502,13 | 569.502,13 |
| Over 90 (%) | 0,6878 | 0,6878 | 0,6878 | 0,6878 |
| Provisão estimada (R$) | 1.283.397,96 | 1.283.397,96 | 1.283.397,96 | 1.283.397,96 |

O mesmo teste também conferiu que a consulta **sem mês** devolve junho (e não a soma dos meses), que o produto `provisao_perda_esperada` difere só pelo arredondamento por grupo, e que o CPF do cliente 1 sai mascarado no app.

O teste cobre a **fonte** do dashboard. O desenho foi conferido na tela em 2026-12-26: indicadores de 82,79 mi, 0,69% e 1,28 mi, e o filtro de produto muda os números. A página do app mostrou R$ 82.794.577,68, 0,69%, R$ 1.283.397,96, 1.867 contratos e o CPF do cliente 1 como `*********64`.

## Evolução pela metric view

| Mês | Saldo devedor (R$) | Saldo over 90 (R$) | Contratos | Provisão (R$) |
|---|---|---|---|---|
| 2024-01 | 11.914.422,61 | 0,00 | 242 | 107.229,80 |
| 2024-02 | 25.213.833,44 | 0,00 | 555 | 232.135,50 |
| 2024-03 | 42.597.552,88 | 0,00 | 900 | 429.681,47 |
| 2024-04 | 55.541.631,24 | 0,00 | 1.234 | 658.079,13 |
| 2024-05 | 70.499.020,77 | 50.000,00 | 1.575 | 924.157,09 |
| 2024-06 | 82.794.577,68 | 569.502,13 | 1.867 | 1.283.397,96 |

## Job

A execução de 120 dias terminou com sucesso: `OK: 37 verificações, nenhuma violação` em `testes_qualidade`, seguida de `semantica` e `sincronizar_app` (`"acao": "atualizada"`).

## Cópia do CI

O primeiro CD da etapa (execução 52005171111) falhou em `testes_qualidade`: 5.511 diferenças sem motivo, porque faltavam os arquivos mensais no Volume do CI (runbook). A trava impediu que a Gold incompleta chegasse ao dashboard e ao app. Depois de copiar os arquivos e recalcular, as 11 tarefas do job terminaram com sucesso, e toda diferença dos 6 meses tem um motivo conhecido.

## Respostas do Genie

Saída de `tools/ask_genie.py`, depois da correção das instruções. O script confere as linhas da consulta e os números e o mês escritos no texto. Na primeira rodada o SQL estava certo nas 5, mas o texto errou em 2: "88,7%" no lugar de 0,89%, e maio citado como o último mês.

### 1. Qual é o saldo total da carteira no último mês?

Confere com a referência: sim

O saldo total da carteira no mês de referência 2024-06 é de R$ 82.794.577,68. Este valor corresponde à posição no fim do mês fechado de junho de 2024.

```sql
SELECT `mes_referencia`, MEASURE(`saldo_devedor`) AS `saldo_total_carteira`
FROM `credit_dev`.`<gold>`.`carteira_credito`
WHERE `mes_referencia` = (SELECT max(`mes_referencia`) FROM `credit_dev`.`<gold>`.`carteira_credito`)
GROUP BY ALL
```

- Genie: `[['2024-06', '82794577.68']]`
- Referência: `[['82794577.68']]`

### 2. Qual é o percentual over 90 por produto no último mês?

Confere com a referência: sim

No mês de referência **2024-06**, o percentual over 90 por produto é o seguinte:
- **Capital de giro:** 0,89%
- **Crédito pessoal:** 0,67%
- **Financiamento de veículo:** 0,30%
- **Consignado:** 0,00%
O produto com maior percentual over 90 é Capital de giro, enquanto Consignado não apresenta contratos com mais de 90 dias de atraso.

```sql
SELECT `mes_referencia`, `produto`, ROUND(MEASURE(`pct_over90`), 2) AS `percentual_over90_em_pontos_percentuais`
FROM `credit_dev`.`<gold>`.`carteira_credito`
WHERE `mes_referencia` = (SELECT max(`mes_referencia`) FROM `credit_dev`.`<gold>`.`carteira_credito`)
GROUP BY ALL
ORDER BY `percentual_over90_em_pontos_percentuais` DESC
```

- Genie: `[['2024-06', 'Capital de giro', '0.89'], ['2024-06', 'Consignado', '0.00'], ['2024-06', 'Crédito pessoal', '0.67'], ['2024-06', 'Financiamento de veículo', '0.30']]`
- Referência: `[['Capital de giro', '0.89'], ['Consignado', '0.00'], ['Crédito pessoal', '0.67'], ['Financiamento de veículo', '0.30']]`

### 3. Quanto é a provisão estimada em cada estágio de risco no último mês?

Confere com a referência: sim

No mês de referência **2024-06**, a provisão estimada em cada estágio de risco foi: 
- **Estágio 1:** R$ 829.830,38
- **Estágio 2:** R$ 111.866,30
- **Estágio 3:** R$ 341.701,28
A provisão estimada é didática, calculada com parâmetros fixos por faixa de atraso, e não representa um modelo de risco real.

```sql
SELECT `mes_referencia`, `estagio_risco`, MEASURE(`provisao_estimada`) AS `provisao_estimada_em_reais` FROM `credit_dev`.`<gold>`.`carteira_credito` WHERE `mes_referencia` = (SELECT max(`mes_referencia`) FROM `credit_dev`.`<gold>`.`carteira_credito`) GROUP BY ALL ORDER BY `estagio_risco` ASC
```

- Genie: `[['2024-06', '1.00', '829830.38'], ['2024-06', '2.00', '111866.30'], ['2024-06', '3.00', '341701.28']]`
- Referência: `[['1.00', '829830.38'], ['2.00', '111866.30'], ['3.00', '341701.28']]`

### 4. Quantos contratos com saldo há em cada segmento no último mês?

Confere com a referência: sim

No mês de referência **2024-06**, há contratos com saldo em três segmentos. Os valores são:
- **Varejo:** 1533 contratos
- **Empresas:** 170 contratos
- **Prime:** 164 contratos
O segmento Varejo possui o maior número de contratos com saldo no último mês disponível.

```sql
SELECT `mes_referencia`, `segmento`, MEASURE(`qtd_contratos`) AS `qtd_contratos`
FROM `credit_dev`.`<gold>`.`carteira_credito`
WHERE `mes_referencia` = (SELECT max(`mes_referencia`) FROM `credit_dev`.`<gold>`.`carteira_credito`)
GROUP BY ALL
ORDER BY `qtd_contratos` DESC
```

- Genie: `[['2024-06', 'Empresas', '170.00'], ['2024-06', 'Prime', '164.00'], ['2024-06', 'Varejo', '1533.00']]`
- Referência: `[['Empresas', '170.00'], ['Prime', '164.00'], ['Varejo', '1533.00']]`

### 5. Qual safra tem o maior saldo no último mês?

Confere com a referência: sim

No mês de referência **2024-06**, a safra com o maior saldo devedor é **2024-05**, com saldo devedor de **R$ 16.276.961,19**. Estes dados são fictícios e didáticos.

```sql
WITH ranked_safra AS (
  SELECT `mes_referencia`, `safra`, MEASURE(`saldo_devedor`) AS `saldo_devedor`,
    RANK() OVER (ORDER BY MEASURE(`saldo_devedor`) DESC) AS `rank_saldo`
  FROM credit_dev.<gold>.carteira_credito
  WHERE `mes_referencia` = (SELECT max(`mes_referencia`) FROM credit_dev.<gold>.carteira_credito)
  GROUP BY ALL
)
SELECT `mes_referencia`, `safra`, `saldo_devedor`
FROM ranked_safra
WHERE `rank_saldo` = 1;
```

- Genie: `[['2024-06', '2024-05', '16276961.19']]`
- Referência: `[['2024-05', '16276961.19']]`
