# Desafio Técnico: Saldo Consolidado por Contrato

Pipeline Medallion (Bronze → Silver → Gold) em **PySpark no AWS Glue 5.1**, com tabelas
**Apache Iceberg V3** no **Glue Data Catalog**, orquestrado por **Step Functions** e provisionado
com **Terraform**. Roda localmente em Docker com o mesmo código.

![Arquitetura](docs/img/arquitetura_atual.png)

> **Para rodar, siga o [COMO_RODAR.md](COMO_RODAR.md).**

## Documentação

| Documento | Conteúdo |
|---|---|
| [docs/01_ARQUITETURA_E_DECISOES.md](docs/01_ARQUITETURA_E_DECISOES.md) | Desenho, camadas, cada decisão com trade-off, escala e dimensionamento |
| [docs/02_RELATORIO_QUALIDADE_DADOS.md](docs/02_RELATORIO_QUALIDADE_DADOS.md) | O que estava errado nos dados, quanto, por quê e como foi tratado |
| [docs/03_PREMISSAS_E_INCONSISTENCIAS.md](docs/03_PREMISSAS_E_INCONSISTENCIAS.md) | Inconsistências do enunciado e premissas de negócio adotadas |
| [docs/05_SPARK_GLUE_CUSTO_E_INGESTAO.md](docs/05_SPARK_GLUE_CUSTO_E_INGESTAO.md) | Otimizações Spark no plano, dimensionamento e custo do Glue com números medidos, formatos de ingestão, Iceberg V2 × V3 |
| [docs/06_GUIA_DO_CODIGO.md](docs/06_GUIA_DO_CODIGO.md) | Mapa do código, funções-chave bloco a bloco, convenção de sinal, circuit breaker |
| [docs/adr/](docs/adr) | 9 registros de decisão (orquestração, Iceberg V3, idempotência, quarentena, atomicidade, dimensionamento...) |
| [docs/img/](docs/img) | Desenhos da arquitetura atual e evoluída (PNG e SVG) |
| [docs/04_MELHORIAS.md](docs/04_MELHORIAS.md) | Arquitetura evoluída (desenho) e melhorias por prioridade |

## Estrutura

```
src/saldo_contrato/
  config.py            tabelas, regra de sinal, limites de DQ (todas as premissas parametrizáveis)
  runtime.py           SparkSession local x Glue, leitura de argumentos
  io.py                escrita idempotente em Iceberg V3 (overwritePartitions)
  logs.py              logging estruturado em JSON
  transforms/          lógica pura (DataFrame → DataFrame), testável sem infraestrutura
    bronze.py  silver.py  gold.py
jobs/                  entry points dos 3 jobs Glue
tests/                 testes unitários das regras (pytest)
infra/terraform/       S3, KMS, Glue Catalog, Glue Jobs, Step Functions, EventBridge, SNS, alarmes
infra/stepfunctions/   definição da máquina de estados (ASL)
infra/glue_dq/         as regras do contrato em DQDL (AWS Glue Data Quality), como caminho de migração
.github/workflows/     CI: testes, calculadora, terraform validate
docker/Dockerfile      imagem equivalente ao Glue 5.1 (Spark 3.5.6 + Iceberg 1.10.0 embutido)
docker-compose.yml     serviço "app" (pipeline) e "terraform" (validação da IaC)
scripts/entrypoint.sh  comandos do container: tudo, testes, pipeline, reprocessar, consultar...
scripts/consultar.py   consultas de demonstração
```

## Como executar (100% Docker)

Pré-requisito: apenas Docker (Docker Desktop no Windows/Mac). Não é preciso ter Java, Python ou
Spark instalados. Copie os dois CSVs do desafio para `dados/`.

```bash
docker compose build                     # uma vez: Spark 3.5.6 + Iceberg 1.10.0 (versões do Glue 5.1)
docker compose run --rm app tudo         # limpa, roda testes, pipeline dos 3 dias e consultas
```

Depois do build, a execução não precisa de internet (o jar do Iceberg fica dentro da imagem).

| Comando | O que faz |
|---|---|
| `docker compose run --rm app testes` | Testes unitários (regras de DQ, sinal, saldo) |
| `docker compose run --rm app pipeline` | Bronze + Silver + Gold para 2026-08-20, 21 e 22 |
| `docker compose run --rm app consultar` | Métricas de DQ, conservação, saldos, `format-version`, snapshots |
| `docker compose run --rm app reprocessar` | Reprocessa 21 a 22 numa execução por camada (cascata): prova de idempotência |
| `docker compose run --rm app plano` | Plano físico do Spark: broadcast, shuffles, agregação parcial, AQE |
| `docker compose run --rm app breaker` | Demonstra o circuit breaker barrando um lote (limite de 5%) |
| `docker compose run --rm app dimensionamento` | Workers e custo do Glue a partir de vazão medida |
| `docker compose run --rm app shell` | Terminal dentro do container |
| `docker compose --profile infra run --rm terraform` | Valida o Terraform (`fmt` + `validate`) |

Com `make` (Linux/Mac): `make build`, `make tudo`, `make reprocessar` etc.

- Spark UI em http://localhost:4040 enquanto um job está rodando.
- O warehouse Iceberg fica visível no host em `./warehouse` (arquivos de metadados e dados).
- Se o Docker tiver pouca memória: `DRIVER_MEMORY=2g docker compose run --rm app tudo`.

### Resultado esperado

| dt_processamento | Bronze | Silver | Quarentena | Σ movimento líquido | Saldo acumulado (Σ contratos) |
|---|---:|---:|---:|---:|---:|
| 2026-08-20 | 66.666 | 60.263 | 6.403 | -54.490.941,31 | -54.490.941,31 |
| 2026-08-21 | 66.666 | 61.392 | 5.274 | -54.916.321,86 | -109.407.263,17 |
| 2026-08-22 | 66.666 | 61.482 | 5.184 | -55.493.680,80 | -164.900.943,97 |

Na Silver, as 183.137 linhas têm 183.137 `id_transacao` distintos: cada transação entra no saldo
no máximo uma vez.

O saldo é negativo porque a abertura é zero (não há saldo inicial no dataset) e, com a regra de
sinal adotada, os débitos dominam (premissas no docs/03). Depois do `reprocessar`, os
números são **idênticos**, e a tabela de snapshots do Iceberg mostra os novos commits.

## Implantação na AWS

```bash
cd infra/terraform
terraform init
terraform apply -var="email_alertas=time@empresa.com"

# publica o código (o zip de módulos é gerado dentro do container)
docker compose run --rm app pacote
aws s3 cp dist/saldo_contrato.zip s3://<bucket_code>/libs/
aws s3 cp jobs/ s3://<bucket_code>/jobs/ --recursive
aws s3 cp dados/cosif_dominio.csv s3://<bucket_lake>/referencia/cosif/

# dispara: grava o lote e o marcador _SUCCESS (o EventBridge inicia a Step Function)
aws s3 cp <lote> s3://<bucket_lake>/landing/fin_contabilidade/dt_processamento=2026-08-20/
aws s3 cp /dev/null s3://<bucket_lake>/landing/fin_contabilidade/dt_processamento=2026-08-20/_SUCCESS

# reprocessamento manual em cascata (corrigir o dia 20 refaz até o último dia publicado)
aws stepfunctions start-execution --state-machine-arn <arn> \
  --input '{"dt_processamento":"2026-08-20","dt_fim":"2026-08-22","reingerir":true}'
```

`reingerir: true` lê de novo o lote corrigido da landing para o primeiro dia; `false` reaproveita a
Bronze. Um lock no DynamoDB garante uma execução do pipeline por vez: uma segunda execução é recusada
e notificada, em vez de gravar em paralelo.

A Step Function chama a Bronze com `--formato_origem parquet` (formato do contrato de dados). Para
testar na AWS com o CSV do desafio, troque esse argumento para `csv` na ASL.

## Testes

`docker compose run --rm app testes` roda 27 testes (o mesmo conjunto roda no CI do GitHub Actions):

- **Unitários** das regras de DQ, da regra de sinal, do estorno, do carry forward e da conservação.
- **Backfill igual ao dia a dia:** reprocessar três dias numa execução dá exatamente o mesmo saldo
  que três execuções diárias.
- **Integração dos jobs** (`tests/test_jobs_ponta_a_ponta.py`): executa o `main()` real dos três
  jobs, com o armazenamento simulado em Parquet. Cobre o pipeline diário, o reprocessamento em
  cascata, a correção reenviada em lote posterior, o circuit breaker e a recusa de lacuna no
  snapshot. O caminho com Iceberg de verdade é exercitado pelo `app tudo`.

## Decisões em uma linha

- **PySpark:** sem UDFs, a execução é toda na JVM, então o desempenho é igual ao de Scala, com
  mais produtividade.
- **Iceberg V3:** commits atômicos (reprocesso seguro), time travel (auditoria) e deletion
  vectors. Trade-off: o Athena ainda não lê V3.
- **Partição `dt_processamento`:** um lote equivale a uma partição, e sobrescrever a partição
  torna o reprocessamento idempotente.
- **Dados inválidos:** quarentena com motivo. Nada é corrigido por inferência nem descartado, e
  há circuit breaker acima de 20% de rejeição.
- **Saldo acumulado:** `saldo(D) = saldo(D-1) + movimento(D)`, com quatro checagens de
  integridade antes de gravar.
- **Broadcast:** só no domínio COSIF. **Cache:** só onde há reuso.
- **Skew:** agregação parcial, AQE e isolamento de chaves nulas.
- **Unicidade:** hash SHA-256 do conteúdo separa cópia exata (uma segue) de conflito (todas retidas);
  um ID já **aprovado** não entra de novo; um ID que só passou pela quarentena pode entrar como correção.
- **Atomicidade da publicação:** checagens antes de gravar; manifesto com o snapshot das 4 tabelas
  Gold gravado por último; consumidor lê com `VERSION AS OF`.
- **Ingestão:** cabeçalho fora do contrato e Parquet sem coluna falham; linha malformada vira quarentena.
- **Dimensionamento:** 8 / 17 / 9 workers G.2X, cerca de US$ 9 por dia, calculados de vazão medida.
- **Reprocessamento em cascata:** um intervalo inteiro numa execução por camada (`--dt_fim`), e
  não um job por dia.
- **Orquestração:** Step Functions (ADR-001), por evento (`_SUCCESS`), com lock de concorrência e retry só para falha técnica.
