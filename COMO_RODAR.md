# Como rodar o projeto, passo a passo

Tudo roda em Docker. Não precisa instalar Java, Python nem Spark.

## Passo 1. Instalar e configurar o Docker (uma vez)

1. Instale o **Docker Desktop** (Windows ou Mac) ou o Docker Engine com o plugin Compose (Linux).
2. Abra o Docker Desktop e espere ele ficar verde ("Engine running").
3. Em **Settings → Resources**, deixe pelo menos **6 GB de memória** e **4 CPUs** para o Docker.
4. Confira no terminal:
   ```
   docker --version
   docker compose version
   ```

## Passo 2. Preparar a pasta

1. Descompacte o `desafio_saldo_contrato.zip`.
2. Abra um terminal (PowerShell no Windows) e entre na pasta:
   ```
   cd caminho/para/desafio_saldo_contrato
   ```
3. Copie os dois CSVs do desafio para a pasta `dados/`, com estes nomes exatos:
   ```
   dados/cosif_dominio.csv
   dados/fin_contabilidade_saldo_contrato.csv
   ```

## Passo 3. Construir a imagem (uma vez, precisa de internet, ~5 min)

```
docker compose build
```

Baixa Python 3.11, Java 17, Spark 3.5.6 e o jar do Iceberg 1.10.0 (as mesmas versões do Glue 5.1).
Depois disso, nenhum comando precisa de internet.

## Passo 4. Rodar, nesta ordem

### 4.1 Testes
```
docker compose run --rm app testes
```
Esperado: `27 passed`.

### 4.2 Pipeline completo
```
docker compose run --rm app tudo
```
Limpa o ambiente, roda os testes, processa os 3 dias (Bronze, Silver e Gold) e mostra as consultas.
Leva alguns minutos, porque cada etapa sobe um Spark novo.

Esperado nas consultas:

| Dia | Silver | Quarentena | Saldo acumulado |
|---|---:|---:|---:|
| 2026-08-20 | 60.263 | 6.403 | -54.490.941,31 |
| 2026-08-21 | 61.392 | 5.274 | -109.407.263,17 |
| 2026-08-22 | 61.482 | 5.184 | -164.900.943,97 |

Confira também:
- `format-version` = 3;
- conservação com `ok = true` nos 3 dias;
- Silver com 183.137 linhas e 183.137 IDs distintos;
- manifesto de publicação com os snapshots preenchidos;
- "Leitura consistente via manifesto" mostrando o saldo do dia 22.

### 4.3 Reprocessamento (prova de idempotência)
```
docker compose run --rm app reprocessar
```
Reprocessa os dias 21 e 22 numa execução por camada. Esperado: **os mesmos números** do 4.2, com
novos snapshots na lista do Iceberg e novas linhas no manifesto.

### 4.4 Circuit breaker
```
docker compose run --rm app breaker
```
Roda o dia 21 com limite de rejeição de 5%. Esperado: `LoteRejeitado` e a mensagem de que a Silver
não foi publicada.

### 4.5 Plano de execução do Spark
```
docker compose run --rm app plano
```
Esperado: `BroadcastHashJoin`, 2 shuffles por `id_transacao` na Silver e 6 por `id_contrato` na Gold.

### 4.6 Dimensionamento e custo
```
docker compose run --rm app dimensionamento
docker compose run --rm app dimensionamento --lookback-dias 7
```
Esperado: 8 / 17 / 9 workers G.2X, 50 minutos, cerca de US$ 8,80 por dia. Com 7 dias de lookback,
a Silver cai para 9 workers.

### 4.7 Validação do Terraform
```
docker compose --profile infra run --rm terraform
```
Esperado: `Success! The configuration is valid.` Diferenças de formatação mostradas pelo `fmt`
não são erro.

## Atalhos

Com `make` (Linux ou Mac): `make build`, `make testes`, `make tudo`, `make reprocessar`,
`make breaker`, `make plano`, `make dimensionamento`, `make terraform`.

Terminal dentro do container: `docker compose run --rm app shell`.
Spark UI enquanto um job roda: http://localhost:4040.
Tabelas Iceberg geradas: pasta `warehouse/`.

## Se algo der errado

| Sintoma | O que fazer |
|---|---|
| `arquivo ... não encontrado` | Os CSVs não estão em `dados/` com os nomes exatos |
| Container morre ou `OutOfMemory` | Aumente a memória do Docker, ou reduza a do Spark: no PowerShell `$env:DRIVER_MEMORY="2g"`; no Mac/Linux `export DRIVER_MEMORY=2g`. Depois rode o comando de novo |
| `port is already allocated` (4040) | Feche outro Spark aberto, ou apague o bloco `ports` do `docker-compose.yml` |
| `openjdk-17-jre-headless has no installation candidate` | Versão antiga do zip. A imagem base precisa ser `python:3.11-slim-bookworm` (primeira linha `FROM` do `docker/Dockerfile`) |
| Build falha ao baixar | Verifique a internet ou o proxy da rede e rode `docker compose build` de novo |
| `bash\r: No such file` (Windows) | O arquivo `.sh` ganhou quebra de linha do Windows. Descompacte de novo o zip original, sem abrir e salvar os `.sh` num editor |
| Erro mencionando Iceberg, `snapshots`, `VERSION AS OF` ou `format-version` | Guarde a saída completa da etapa que falhou e reporte |
| `WARN ... version-hint.text does not exist` | Não é erro: o catálogo local procura esse arquivo antes de criar a tabela. A versão atual do zip já esconde esse aviso |
| Quer começar do zero | `docker compose run --rm app limpar` |

## Ordem sugerida no dia da apresentação

1. Antes de entrar: `docker compose run --rm app tudo` (deixa tudo pronto).
2. Ao vivo: `reprocessar` (idempotência), depois `breaker`.
3. Se perguntarem de Spark ou de custo: `plano` e `dimensionamento`.
