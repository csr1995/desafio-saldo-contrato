# Registros de Decisão de Arquitetura (ADR)

Cada decisão relevante tem um registro curto: contexto, decisão, alternativas, consequências e
quando revisitar. Formato de Michael Nygard. Status possíveis: Aceita, Substituída, Revisitar.

| ADR | Decisão | Status |
|---|---|---|
| [001](ADR-001-orquestracao-step-functions.md) | Orquestração com Step Functions (e não Glue Workflows ou MWAA) | Aceita |
| [002](ADR-002-iceberg-v3.md) | Tabelas Apache Iceberg V3 | Aceita, com risco de consumo via Athena |
| [003](ADR-003-idempotencia-overwrite-particao.md) | Idempotência por sobrescrita de partição (e não MERGE) | Aceita |
| [004](ADR-004-quarentena-e-circuit-breaker.md) | Quarentena sem correção + circuit breaker de 20% | Aceita |
| [005](ADR-005-pyspark.md) | PySpark (e não Scala) | Aceita |
| [006](ADR-006-publicacao-atomica-manifesto.md) | Publicação atômica por manifesto de snapshots | Aceita; WAP com branches é a evolução |
| [007](ADR-007-saldo-por-intervalo.md) | Saldo acumulado calculado por intervalo | Aceita |
| [008](ADR-008-unicidade-aprovados-e-hash.md) | Unicidade contra aprovados + hash SHA-256 para cópia exata | Aceita |
| [009](ADR-009-dimensionamento-glue.md) | Dimensionamento dos workers por vazão medida | Aceita, a recalibrar com volume real |
