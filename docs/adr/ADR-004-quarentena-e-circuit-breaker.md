# ADR-004: Quarentena sem correção e circuit breaker

**Status:** Aceita

## Contexto
8,4% das linhas violam o contrato. O dado é regulatório e não há a quem perguntar o valor certo.

## Decisão
1. Não corrigir por inferência e não descartar: o que viola o contrato vai para a quarentena com
   todos os campos e todos os motivos.
2. Publicar o que é válido; o fechamento das 06:00 não depende de 8% de dado ruim.
3. **Circuit breaker:** se a rejeição do lote passar de 20%, a Silver não é publicada e o job falha
   com `LoteRejeitado`. Quarentena e métricas são gravadas ANTES de barrar, para a investigação.
4. Provar a conservação: Bronze = Silver + Quarentena, por agência e por dia.

## Como funciona o gate (o "controle de limiar")
`pct = registros em quarentena / registros do lote x 100`. Se `pct > limite_rejeicao_pct` (padrão
20, parâmetro do job), lança `LoteRejeitado`. Na Step Function, esse erro vai para um ramo próprio:
não re-tenta (o dado não muda numa nova tentativa), notifica "lote rejeitado" e libera o lock.
Demonstração: `docker compose run --rm app breaker` roda o dia 21 (7,9% de rejeição) com limite de
5% e mostra o lote barrado.

## Por que 20%
A rejeição observada é de 8% a 10% por dia. 20% é o dobro do pior dia: só um problema sistêmico na
origem passa disso. É ponto de partida; com o histórico de `silver.dq_metricas`, o limite vira
estatístico por regra (média + 3 desvios), que pega um salto numa regra específica mesmo com o
total abaixo de 20%.

## Alternativas
- Corrigir na Silver (ex.: derivar `id_conta` do `id_contrato`): rejeitada, é imputação em dado
  regulatório. Vira regra explícita só se o owner formalizar.
- Barrar o lote inteiro com qualquer erro: atrasaria todo fechamento por poucos registros.

## Revisitar quando
O owner definir regras de correção oficiais, ou houver histórico suficiente para o limite estatístico.
