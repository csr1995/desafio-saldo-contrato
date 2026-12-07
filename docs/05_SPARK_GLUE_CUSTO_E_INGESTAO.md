# Spark, Glue, custo e formatos de ingestão

Este documento responde, com números e com o lugar no código, às perguntas de otimização Spark,
dimensionamento do Glue, custo e tratamento de formatos na ingestão.

## 1. Otimizações Spark: o que foi feito, onde, e como provar

Para ver cada uma no plano físico: `docker compose run --rm app plano`.

| Otimização | Onde no código | O que aparece no plano | Por quê |
|---|---|---|---|
| Schema explícito, sem `inferSchema` | `transforms/bronze.py`, `SCHEMA_ORIGEM` | `FileScan csv` com `ReadSchema` fixo | Inferência lê o arquivo duas vezes e pode adivinhar tipo errado |
| Broadcast do domínio COSIF | `transforms/silver.py`, `F.broadcast(dominio)` | `BroadcastHashJoin ... BuildRight` | 8 linhas vão a cada executor; os 300 mi não são embaralhados |
| Um shuffle por chave na Silver | `Window.partitionBy("id_transacao")` + join com histórico pela mesma chave | 2 `Exchange hashpartitioning(id_transacao)`, um de cada lado do `SortMergeJoin` | O lado do lote já chega particionado pela window: o join não embaralha o lote de novo |
| Agregação parcial antes do shuffle | `transforms/gold.py`, `groupBy("id_contrato", ...)` | `HashAggregate(partial_...)` antes do `Exchange` | Uma conta com 1 milhão de lançamentos vira poucas linhas antes de trafegar: neutraliza o skew |
| AQE | `runtime.py`: `adaptive.enabled`, `coalescePartitions`, `skewJoin` | `AdaptiveSparkPlan` (o script mostra o plano inicial, `isFinalPlan=false`; o final, já ajustado pelo AQE, aparece no Spark UI) | Ajusta o número de partições pós-shuffle e quebra partições desbalanceadas em joins |
| Pruning de partição | Leitura por `dt_processamento` (`io.ler_particao`) | `PartitionFilters` / filtros empurrados ao Iceberg | Lê só o dia, não 15 anos |
| Cache só onde há reuso | `silver_qualidade.py` (`MEMORY_AND_DISK`), `gold_saldos.py` | `InMemoryTableScan` | O classificado é lido 3 vezes; cache sem reuso só gasta memória |
| Sem UDF Python | Todo o código usa funções nativas | Não há `BatchEvalPython` nem `ArrowEvalPython` | UDF Python tira cada linha da JVM: é o maior custo evitável em PySpark |
| Arquivos de 256 MB, distribuição por hash | `config.ICEBERG_TBLPROPERTIES` | Commit Iceberg com poucos arquivos por partição | Evita *small files* (leitura lenta e metadados inchados) |
| Isolamento de chave nula antes de agregar | 2.411 linhas sem `id_conta` vão para quarentena na Silver | n/a | Seriam uma única partição gigante no `groupBy(id_conta)` |

**Leitura honesta do plano da Gold:** são 6 shuffles, todos por `id_contrato` (grade de
contratos, movimento e abertura). A otimização seguinte é *bucketing* por `id_contrato` nas tabelas
de saldo, para o Spark juntar bucket com bucket sem embaralhar (storage-partitioned join). Está no
docs/04.

**Quando cada otimização atrapalha:**
- Broadcast de uma tabela que cresceu: estoura a memória do driver e dos executores.
- Cache de um DataFrame lido uma vez só: ocupa a memória que o shuffle precisa e causa spill.
- AQE com poucas partições iniciais: não tem o que coalescer; o valor inicial de
  `spark.sql.shuffle.partitions` deve ser alto (2 a 3 vezes o total de cores).
- Salting para skew: aumenta o shuffle; só com evidência no Spark UI.

## 2. Dimensionamento do Glue, com números

`docker compose run --rm app dimensionamento` reproduz a conta. O método está em
[ADR-009](adr/ADR-009-dimensionamento-glue.md).

### 2.1 O que foi medido

| Medida | Valor | Como |
|---|---|---|
| Bytes por linha em CSV | 157,5 | Arquivo do desafio / nº de linhas |
| Bytes por linha em Parquet zstd | 33,9 | Gravando o dataset tipado em Parquet zstd |
| Vazão Bronze | 18 mil linhas/s/vCPU | Benchmark com 1 milhão de linhas, local |
| Vazão Silver | 11 mil linhas/s/vCPU | Idem |
| Vazão Gold | 14 mil linhas/s/vCPU | Idem |

O benchmark rodou em 2 cores físicos. As vazões foram divididas como se fossem 4 vCPUs: um vCPU da
AWS é um *hyperthread*, e o ambiente local não tem a latência do S3. É um desconto conservador.

### 2.2 Resultado (300 mi transações/dia, G.2X, margem 1,5x)

| Job | Linhas | Alvo | Workers (teto) | DPU-hora | US$/dia |
|---|---:|---:|---:|---:|---:|
| Bronze | 300 mi | 10 min | 8 | 2,7 | 1,17 |
| Silver | 300 mi + 9 bi IDs do lookback | 20 min | 17 | 11,3 | 4,99 |
| Gold | 620 mi (transações + grade de contratos) | 20 min | 9 | 6,0 | 2,64 |
| **Total** | | **50 min** | | **20,0** | **8,80** |

Cerca de US$ 264 por mês, a US$ 0,44 por DPU-hora (Glue 5.1, us-east-1). Em `sa-east-1` o preço é
maior: conferir na calculadora da AWS e passar `--preco-dpu-hora`.

### 2.3 O que a conta revela
- **O lookback de unicidade domina a Silver.** 30 dias × 300 mi = 9 bilhões de IDs lidos por dia.
  Com janela de 7 dias, a Silver cai de 17 para 9 workers e o total para cerca de US$ 194 por mês.
  É a primeira otimização a medir (ou o índice bucketizado do docs/04).
- **O SLA de 1 hora fecha:** 50 minutos de processamento mais cerca de 1 minuto de partida por job.
- **Memória:** o lote do dia ocupa cerca de 10 GB em Parquet, cerca de 41 GB descomprimido, contra
  cerca de 256 GB úteis na Silver. O cache cabe; `MEMORY_AND_DISK` cobre o excedente.

### 2.4 Por que essas escolhas
- **G.2X:** 32 GB por worker reduzem spill na window e no join da Silver.
- **Auto scaling:** o número de workers é o teto; o Glue usa só o necessário.
- **Timeout ≈ 3x o alvo** (30, 60 e 60 min): somados, 150 min cabem na janela de 4 h com folga para
  uma reexecução.
- **Sem Flex:** a capacidade ociosa pode atrasar a partida; incompatível com o SLA.

### 2.5 Como fechar o dimensionamento de verdade
1. Rodar com 10%, 50% e 100% do volume real.
2. No Spark UI: tempo por stage, *spill* (memória e disco), *skew* (tarefa mais lenta x mediana).
3. Nas métricas do Glue: uso de CPU e memória dos executores, workers efetivamente alocados.
4. Recalibrar vazão, workers e `spark.sql.shuffle.partitions`.

## 3. Modelo de custo do Glue

- **Unidade:** DPU (Data Processing Unit) = 4 vCPU e 16 GB. G.1X = 1 DPU, G.2X = 2 DPU, G.4X = 4 DPU.
- **Cobrança:** por segundo, com mínimo de 1 minuto por execução (Glue 2.0 em diante).
- **Fórmula:** `custo = nº de workers × DPU por worker × horas × preço do DPU-hora`.
- **Exemplo da própria AWS:** job de 15 minutos com 6 DPU a US$ 0,44 = 6 × 0,25 × 0,44 = US$ 0,66.
- **Auto scaling** cobra os workers efetivamente usados em cada momento, não o teto.
- **Outros custos do pipeline** (pequenos perto do Glue): S3 (armazenamento e requisições), Step
  Functions (por transição), DynamoDB (lock, sob demanda), CloudWatch Logs.
- **Alavancas de custo:** reduzir o lookback, Flex para backfill fora da janela, manutenção de
  arquivos Iceberg (menos arquivos = menos requisições), EMR Serverless em volume alto e constante.

## 4. Formatos de dados na ingestão

O contrato prevê Parquet particionado; o desafio entregou CSV único com tudo como texto. A Bronze
trata os dois pelo mesmo caminho e falha de forma explícita quando o arquivo foge do contrato.

| Situação | Tratamento | Onde |
|---|---|---|
| Inferência de tipo | Nunca. Schema explícito com tudo `string`; a tipagem é feita pelo contrato com `try_cast` | `bronze.py` |
| Valor que não converte (ex.: `12,50`, `S` em booleano) | Vira nulo, o campo vai para `_erros_conversao` → R02 na Silver | `tipar_transacoes` |
| Linha com campos a mais ou a menos | Linha inteira em `_registro_corrompido` (modo PERMISSIVE) → R09 na Silver | `ler_csv` |
| Cabeçalho fora do contrato (coluna trocada ou renomeada) | `enforceSchema=false`: o Spark confere o cabeçalho e o job falha com `FormatoOrigemInvalido` | `ler_csv` + job Bronze |
| Parquet sem coluna do contrato | Falha com `FormatoOrigemInvalido` listando as colunas | `ler_parquet_contrato` |
| Parquet com coluna a mais (schema drift) | Ignorada, com alerta `schema_drift` no log | `ler_parquet_contrato` |
| Parquet com tipo diferente do contrato | Convertido para texto e tipado como o CSV: o contrato é a referência | `ler_parquet_contrato` |
| Vazio e espaços | `trim` e string vazia vira nulo (vazio e nulo são a mesma violação) | `_limpo` |
| Booleano | Só `true`/`false`; `1`, `S`, `sim` são erro de tipo, não verdadeiro | `tipar_transacoes` |
| Timezone | Sessão em `America/Sao_Paulo`: `to_date(dt_lancamento)` não muda de dia conforme o cluster | `runtime.py` |
| Formato não suportado | Falha explícita | job Bronze |

**Um detalhe que pega muita gente:** `spark.read.csv(...).count()` não confere o cabeçalho. O Spark
poda as colunas e nem as lê. A checagem só acontece quando as colunas são lidas; por isso o job faz a
primeira ação sobre o DataFrame tipado em cache. Há teste para isso.

**Por que tudo como texto na leitura:** se o Spark convertesse direto, um valor inválido viraria
nulo sem rastro. Lendo como texto e convertendo com `try_cast`, sabemos exatamente qual campo de qual
linha não converteu, e isso vira motivo de quarentena.

## 5. Iceberg V2 × V3, em uma tabela

Detalhe completo em [ADR-002](adr/ADR-002-iceberg-v3.md).

| | V2 | V3 |
|---|---|---|
| Deleção por linha | Delete files mesclados na leitura | Deletion vectors (bitmap por arquivo) |
| Linhagem | Não | Row lineage por linha |
| Coluna nova com default | Não | Sim |
| Partição multi-coluna por transformação | Não | Sim |
| Quem lê | Amplo | Glue 5.1+, Spark com Iceberg 1.10+; Athena ainda não |
