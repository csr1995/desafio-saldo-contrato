# ADR-007: Saldo acumulado calculado por intervalo

**Status:** Aceita

## Contexto
Saldo é acumulado: `saldo(D) = saldo(D-1) + movimento(D)`. Corrigir um dia antigo exige recalcular
todos os seguintes. Com um job por dia, corrigir um dia de 30 dias atrás seriam cerca de 30 horas.

## Decisão
Uma única implementação calcula qualquer intervalo de datas numa execução: movimento por contrato e
dia, grade contrato × data (carry forward), soma acumulada por window. A execução diária é o mesmo
cálculo com intervalo de 1 dia.

## Provas
Teste de equivalência (3 dias de uma vez = 3 execuções diárias) e a mesma prova com os dados reais:
diferença zero. Quatro checagens de integridade por data antes de gravar.

## Consequências
- A Gold de produção faz 6 shuffles por `id_contrato` (ver `docker compose run --rm app plano`);
  bucketing por `id_contrato` é a otimização seguinte (docs/04).
- Backfill longo roda fora da janela noturna, com workers e timeout sobrescritos na execução.
