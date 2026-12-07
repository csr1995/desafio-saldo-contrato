# ADR-008: Unicidade contra os aprovados e hash SHA-256

**Status:** Aceita

## Contexto
O contrato pede `id_transacao` único globalmente. O arquivo tem IDs repetidos com conteúdo diferente,
e em produção o caso mais comum é o reenvio idêntico.

## Decisão
- **No lote**, comparando o hash SHA-256 do conteúdo de negócio (`_hash_registro`, calculado na Bronze):
  - conteúdos diferentes com o mesmo ID → todas as ocorrências para a quarentena (R03);
  - cópias idênticas → uma segue, as cópias vão para a quarentena (R10).
- **Entre dias**: compara só com os IDs **aprovados** (Silver) dos 30 dias anteriores (R04). Um ID
  que só passou pela quarentena pode entrar depois, como correção reenviada.
- Garantia: cada `id_transacao` entra no saldo no máximo uma vez.

## Por que não comparar com tudo que chegou (Bronze)
Barraria para sempre a correção de um registro que foi para a quarentena. Foi o desenho da primeira
versão, corrigido na revisão.

## Limites
- Janela de 30 dias: duplicata mais antiga passa. É também a parte mais cara da Silver (9 bilhões de
  IDs lidos por dia na volumetria de produção; ver `scripts/dimensionamento.py`). Evolução: índice
  global bucketizado por `id_transacao` (docs/04).
- Sem um `id_transacao_original` na origem, não se distingue correção de nova duplicata.
