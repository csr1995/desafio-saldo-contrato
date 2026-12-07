# ADR-009: Dimensionamento dos workers por vazão medida

**Status:** Aceita, a recalibrar com o volume real

## Decisão
G.2X (8 vCPU, 32 GB, 2 DPU), auto scaling ligado, teto de 8 / 17 / 9 workers (Bronze / Silver / Gold),
timeouts de 30 / 60 / 60 minutos. Valores saídos de `scripts/dimensionamento.py`.

## Método
1. Volume por job: 300 mi transações; a Gold processa também a grade de 320 mi contratos.
2. Vazão medida em benchmark local com 1 milhão de linhas, descontada para vCPU: 18 mil (Bronze),
   11 mil (Silver) e 14 mil (Gold) linhas por segundo por vCPU.
3. Workers = vCPU-segundos / (8 vCPU × tempo-alvo) + 1 driver, × 1,5 de margem.
4. Custo = workers × 2 DPU × horas × US$ 0,44 (Glue 5.1, us-east-1; cobrança por segundo, mínimo de
   1 minuto). Resultado: cerca de 20 DPU-hora e US$ 9 por dia.

## Por que G.2X e não G.1X
A Silver faz window e join por `id_transacao` e mantém o lote em cache: 32 GB por worker reduz spill.
G.1X serviria para a Bronze sozinha; padronizar simplifica a operação.

## Por que não FLEX
Execução Flex usa capacidade ociosa e pode atrasar a partida: incompatível com o SLA de 1 hora.

## Revisitar quando
O benchmark com 10%, 50% e 100% do volume real estiver disponível (tempo por stage, spill e skew no
Spark UI).
