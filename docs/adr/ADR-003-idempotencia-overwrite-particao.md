# ADR-003: Idempotência por sobrescrita de partição

**Status:** Aceita

## Contexto
Reprocessar um dia (falha, correção do produtor) não pode duplicar dado nem deixar leitores verem
dado pela metade.

## Decisão
Toda tabela diária é particionada pelo dia e gravada com `overwritePartitions()` (INSERT OVERWRITE
dinâmico): rodar o dia D de novo substitui só a partição D, em um commit atômico por tabela.

## Alternativa: MERGE INTO
Aplica mudanças por chave. É o certo para atualizações incrementais (CDC) ou tabela de estado. Aqui
o lote é completo por dia: sobrescrever é mais simples e mais barato que um join com a tabela-alvo.

## Premissa que sustenta a decisão
**Cada lote traz o dia inteiro.** Complemento solto de um dia já recebido apagaria o que veio antes.
Está escrito como premissa do contrato (docs/03, 2.9).

## Consequências
- Rodar duas vezes o mesmo dia dá exatamente o mesmo resultado (testado ponta a ponta).
- O manifesto de publicação (ADR-006) é a única tabela append-only: guarda o histórico de publicações.

## Revisitar quando
A origem passar a mandar CDC (DMS) ou complementos: Bronze vira append por arquivo e a Silver passa a
MERGE por `id_transacao`.
