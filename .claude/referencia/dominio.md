# Domínio de negócio do credit-lakehouse

Tudo aqui é fictício e didático. Nenhuma regra vem de um banco real.

## Entidades e onde nascem

| Entidade | Onde nasce | Volume inicial (ajustável) | Muda como |
|---|---|---|---|
| `clientes` | Lakebase | 5.000 | Atualizações de renda, segmento e agência (alimenta o SCD tipo 2) |
| `propostas` | Lakebase | cerca de 8.000 por ano simulado | Inserção; aprovadas e recusadas ficam registradas |
| `contratos` | Lakebase | as propostas aprovadas | Inserções e renegociações; a data de origem define a safra |
| `parcelas` | Lakebase | uma por mês de cada contrato | Pagamento e atraso atualizam o status |
| `pagamentos` | Lakebase | um por parcela paga | Inserção (alguns chegam atrasados ou órfãos) |
| `eventos_cobranca` | Lakebase | um por contato de cobrança | Só inserções, com anotação em texto livre (classificada com IA no bônus IA) |
| `bureau_mensal` | CSV no Volume | um por cliente por mês | Arquivo novo a cada mês |
| `scr_mercado_mensal` | CSV no Volume | um por cliente por mês | Arquivo novo a cada mês; em algum mês ganha uma coluna nova |

Toda tabela do Lakebase tem chave primária e `updated_at`, usado pela extração incremental.

## Como o gerador funciona

- Cada execução avança um **relógio simulado** de um dia, grava as mudanças no Lakebase e, no fechamento do mês, deixa os arquivos mensais no Volume.
- O estado do relógio fica guardado (por exemplo, numa tabela `sim_relogio` no Lakebase), para que cada execução continue de onde a anterior parou.
- A **seed fixa** garante o mesmo resultado em toda execução, então os testes conferem números conhecidos. A aleatoriedade de cada dia deriva da seed base mais a data simulada, e não da ordem das chamadas.
- Volumes pequenos por padrão, para não estourar a cota da Free Edition. Um parâmetro permite gerar vários dias de uma vez (carga inicial).

## As 12 regras

As regras 1 a 6 entram na etapa 0; as regras 7 a 12, na etapa 1.

1. **Perfil.** PF ou PJ. A renda segue uma distribuição assimétrica: muitos clientes com renda baixa e poucos com renda alta. O segmento (Varejo, Prime ou Empresas) sai da renda.
2. **Score de bureau.** De 300 a 900. Sobe com a renda e cai com o histórico de atraso do próprio cliente.
3. **Produtos.** Crédito pessoal, consignado e veículo para PF; capital de giro para PJ. Cada um tem uma faixa de taxa e de prazo.
4. **Taxa.** Taxa base do produto mais um spread que cresce quando o score cai.
5. **Aprovação.** Recusada se a parcela passar de 30% da renda ou se o score ficar abaixo do mínimo do produto. As recusas ficam registradas.
6. **Parcela.** Tabela Price, com saldo devedor amortizado mês a mês:
   `PMT = PV · i / (1 − (1 + i)^(−n))`, em que PV é o valor contratado, i a taxa mensal e n o prazo em meses.
7. **Pagamento.** A chance de atraso no mês depende do score e do produto; o consignado quase nunca atrasa. O atraso evolui em faixas (em dia, 1–30, 31–60, 61–90, mais de 90 dias), e o cliente pode voltar a pagar.
8. **Renegociação.** Um contrato com 60 dias ou mais de atraso pode virar um contrato novo, ligado ao original, com prazo maior.
9. **Estágio de risco.** Didático, inspirado na Resolução CMN 4.966: estágio 1 até 30 dias de atraso, estágio 2 de 31 a 90, estágio 3 acima de 90.
10. **Mudança cadastral.** Cerca de 2% dos clientes mudam renda, segmento ou agência por mês. É isso que alimenta o SCD tipo 2.
11. **Sazonalidade.** Mais concessões em dezembro, menos em janeiro.
12. **Sujeira proposital.** Cada tipo tem um tratamento definido na Silver:

| Sujeira | Onde | Tratamento na Silver |
|---|---|---|
| CPF com e sem máscara | `clientes` | Padronizar e validar o dígito verificador |
| Data em dois formatos | `bureau_mensal` | Converter com os dois formatos; o que falhar vai para quarentena |
| Linha duplicada | arquivos mensais | Remover duplicatas pela chave natural |
| Pagamento que chega depois do fechamento do mês | `pagamentos` | Reprocessar o mês afetado com MERGE |
| Pagamento sem contrato | `pagamentos` | Quarentena e alerta |
| Coluna nova no arquivo | `scr_mercado_mensal` | Evolução de schema no Auto Loader, com a coluna `_rescued_data` |

Os CPFs são gerados com dígito verificador válido, mas **fictícios**. Nunca use CPF real.

## Modelo de dados (Gold, estrela Kimball)

- **Dimensões**: `dim_cliente` (SCD tipo 2), `dim_produto`, `dim_tempo`, `dim_safra`.
- **Fatos**: `fct_carteira_mensal` (saldo, dias de atraso e estágio de risco por contrato e mês) e `fct_pagamentos`.

## Produtos de dados (cada um com contrato em `contracts/`)

| Produto | Pergunta que responde | Regra de qualidade no contrato |
|---|---|---|
| `carteira_por_safra` | Como cada safra de concessão se comporta ao longo dos meses? | Soma de saldos igual à da `fct_carteira_mensal` no mesmo mês |
| `inadimplencia_over90` | Quanto da carteira está com mais de 90 dias de atraso, por produto e segmento? | Percentual entre 0 e 100; nenhum contrato sem produto |
| `provisao_perda_esperada` | Qual é a provisão estimada por PD × LGD × EAD, nos estágios da Resolução CMN 4.966? | EAD maior ou igual a zero; estágio sempre 1, 2 ou 3 |

A provisão é **didática**: PD e LGD são parâmetros fixos por faixa de atraso, não um modelo de risco de verdade. O README precisa dizer isso.

## Dados sensíveis

- CPF e renda recebem tag de PII no Unity Catalog e máscara de coluna.
- Um filtro de linha limita cada agência aos próprios clientes.

## Reconciliação entre fontes

A Gold confere a carteira calculada a partir do Lakebase contra o `scr_mercado_mensal` e o `bureau_mensal`, por cliente e mês. O "Pronto quando" da etapa 3 exige 100% de fechamento, ou cada diferença explicada por uma regra conhecida (por exemplo, um pagamento atrasado ainda não reprocessado).
