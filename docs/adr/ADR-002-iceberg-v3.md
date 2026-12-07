# ADR-002: Tabelas Apache Iceberg V3

**Status:** Aceita, com risco registrado

## Contexto
O enunciado exige Iceberg V3. O dado é regulatório: precisa de reprocessamento seguro, auditoria
do que foi publicado e retenção de 15 anos.

## Decisão
Todas as tabelas em Iceberg com `format-version = 3`, no Glue 5.1 (Iceberg 1.10, primeira versão do
Glue com V3), catalogadas no Glue Data Catalog.

## Iceberg e não Parquet puro
Commit atômico, time travel, evolução de schema, MERGE/DELETE e planejamento de leitura por
metadados. Parquet puro no S3 não tem nenhum desses.

## V3 e não V2

| | V2 | V3 |
|---|---|---|
| Deleção em nível de linha | Delete files (por posição ou por igualdade), lidos e mesclados em cada leitura | **Deletion vectors**: bitmap binário por arquivo (Puffin); MERGE/DELETE mais baratos e leitura mais rápida |
| Linhagem de linha | Não | **Row lineage**: id e sequência da última alteração por linha (auditoria) |
| Default de coluna | Não | **Default values**: coluna nova com valor padrão, sem reescrever dados |
| Transformações de partição | Uma coluna por transformação | **Multi-argumento** (particionar/ordenar por expressão de várias colunas) |
| Tipos | Os tradicionais | Novos tipos (ex.: variant, timestamp em nanossegundos, geoespaciais) |
| Compatibilidade | Ampla (Athena, Redshift, EMR, Glue) | **Restrita**: exige leitores recentes |

O ganho que mais importa aqui é o deletion vector, que torna barato o MERGE da tabela de saldo
atual proposta na evolução (docs/04), e o row lineage, útil para auditoria.

## Consequências e riscos
- **O Athena ainda não lê V3** ("Cannot read unsupported version 3"). Se a contabilidade consulta
  via Athena, isso bloqueia. Mitigação: manter a Gold de consumo em V2 até o suporte chegar, ou
  servir a leitura por Redshift/EMR.
- A migração V2 → V3 é um `ALTER TABLE ... SET TBLPROPERTIES ('format-version'='3')`, mas **não tem
  volta**. Todo leitor precisa suportar V3 antes.
- Localmente, a imagem Docker usa as mesmas versões do Glue 5.1 (Spark 3.5.6, Iceberg 1.10.0).

## Revisitar quando
O Athena passar a ler V3, ou se surgir consumidor que não suporte V3.
