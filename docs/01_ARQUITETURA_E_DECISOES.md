# Arquitetura e Decisões Técnicas

## 1. Visão geral

![Arquitetura da solução](img/arquitetura_atual.png)

Arquivos do desenho: `img/arquitetura_atual.png` (apresentação) e `img/arquitetura_atual.svg` (vetorial).
Versão Mermaid editável:

```mermaid
flowchart LR
    subgraph Origem
        SRC[Sistema contábil<br/>lote diário + _SUCCESS]
    end
    subgraph S3["Amazon S3 (KMS, versionado)"]
        LND[landing/<br/>dt_processamento=D/]
        REF[referencia/cosif/]
    end
    subgraph Orquestracao["Orquestração"]
        EB[EventBridge<br/>Object Created _SUCCESS]
        SFN[Step Functions<br/>Bronze → Silver → Gold<br/>retry + catch + SNS]
    end
    subgraph Glue["AWS Glue 5.1 (Spark 3.5.6 + Iceberg 1.10)"]
        JB[Job Bronze<br/>tipagem do contrato]
        JS[Job Silver<br/>regras de DQ + circuit breaker]
        JG[Job Gold<br/>saldos + checagens]
    end
    subgraph Lake["Tabelas Iceberg V3 · Glue Data Catalog"]
        B[(bronze.fin_contabilidade_saldo_contrato)]
        S[(silver.fin_contabilidade_saldo_contrato)]
        Q[(silver.fin_contabilidade_quarentena)]
        M[(silver.dq_metricas)]
        G1[(gold.saldo_contrato_diario)]
        G2[(gold.saldo_conta_diario)]
        G3[(gold.classificacao_cosif_diaria)]
        G4[(gold.reconciliacao_agencia_diaria)]
    end
    OBS[CloudWatch Logs JSON + métricas<br/>Alarmes → SNS]

    SRC --> LND --> EB --> SFN
    SFN --> JB --> B
    REF --> JB
    SFN --> JS
    B --> JS --> S & Q & M
    SFN --> JG
    S --> JG --> G1 & G2 & G3 & G4
    G1 -. snapshot D-1 .-> JG
    Glue -.-> OBS
    SFN -.-> OBS
```

Versão em texto, para quem abrir fora de um visualizador Mermaid:

```
Lote D (S3 landing) ──_SUCCESS──▶ EventBridge ──▶ Step Functions
                                                     │
          ┌──────────────────────────────────────────┼─────────────────────────────┐
          ▼                                          ▼                             ▼
   Glue Bronze                                 Glue Silver                    Glue Gold
   CSV/Parquet → tipado                        8 regras DQ                    saldo D = saldo D-1 + mov D
   (nada descartado)                           válidos | quarentena | métricas  checagens antes de gravar
          │                                          │                             │
          ▼                                          ▼                             ▼
   bronze.* (Iceberg V3)                       silver.* (Iceberg V3)          gold.* (Iceberg V3)
                          todas particionadas por dia · registradas no Glue Data Catalog
```

## 2. Camadas

| Camada | Tabela | Grão | Partição | Escrita |
|---|---|---|---|---|
| ref | `cosif_dominio` | código COSIF | não | substituição total |
| Bronze | `fin_contabilidade_saldo_contrato` | linha recebida | `dt_processamento` | overwrite da partição |
| Silver | `fin_contabilidade_saldo_contrato` | transação aprovada | `dt_processamento` | overwrite da partição |
| Silver | `fin_contabilidade_quarentena` | transação reprovada + motivos | `dt_processamento` | overwrite da partição |
| Silver | `dq_metricas` | regra × lote | `dt_processamento` | overwrite da partição |
| Gold | `saldo_contrato_diario` | contrato × dia (snapshot completo) | `dt_referencia` | overwrite da partição |
| Gold | `saldo_conta_diario` | conta × dia | `dt_referencia` | overwrite da partição |
| Gold | `classificacao_cosif_diaria` | tipo_contrato × COSIF × dia | `dt_referencia` | overwrite da partição |
| Gold | `reconciliacao_agencia_diaria` | agência × dia | `dt_referencia` | overwrite da partição |

**Papel de cada camada:**
- **Bronze:** fiel à origem, tipada conforme o contrato, **sem filtro**. Se uma regra da Silver
  estiver errada, dá para reprocessar sem pedir o arquivo de novo.
- **Silver:** o dado em que se pode confiar. Separa válidos de inválidos, mede a qualidade e
  enriquece com o domínio COSIF.
- **Gold:** produto de dados para a contabilidade, já no formato do consumo.

## 3. Decisões e trade-offs

Cada decisão abaixo tem um registro formal em [docs/adr](adr/README.md). Otimizações Spark,
dimensionamento e custo com números medidos, e formatos de ingestão estão no
[docs/05](05_SPARK_GLUE_CUSTO_E_INGESTAO.md).

Cada decisão traz o motivo, a alternativa considerada e quando a escolha deixaria de ser a ideal.

### 3.1 PySpark e não Scala
- **Por quê:** toda a lógica é expressa com a API de DataFrame e funções nativas (`when`,
  `window`, `max_by`, `try_cast`), executadas pelo Catalyst/Tungsten na JVM. Nesse caso o
  desempenho do PySpark é o mesmo do Scala, porque o Python só monta o plano. Some-se a isso
  a maior produtividade, o fato de ser o padrão do Glue e a maior base de pessoas para manter.
- **Quando Scala seria melhor:** com UDFs pesadas (cada linha sairia da JVM para o Python) ou
  com necessidade de Dataset tipado em tempo de compilação. Aqui **não há UDF Python**.

### 3.2 AWS Glue 5.1
- **Por quê:** é o requisito, é serverless (sem cluster para operar), tem auto scaling e é a
  primeira versão do Glue com **Iceberg V3** (Iceberg 1.10, Spark 3.5.6).
- **Alternativas:**
  - **EMR / EMR Serverless:** mais controle de tuning e custo menor em volume constante e alto,
    mas com mais operação.
  - **DMS:** serve para replicar banco transacional (CDC), não para processar. Entraria **antes**
    da landing, se a origem fosse um banco e não um arquivo.

### 3.3 Apache Iceberg e não Parquet puro no S3
Parquet puro é só um formato de arquivo. Iceberg é um formato de **tabela**, e aqui isso faz
diferença:

| Necessidade | Parquet puro | Iceberg |
|---|---|---|
| Reprocessar um dia sem leitor ver dado pela metade | Sobrescrita não atômica no S3 | Commit atômico (snapshot) |
| Auditoria ("qual saldo foi publicado no dia X?") | Não existe | Time travel por snapshot |
| Mudar schema (nova coluna) | Reescrever ou conviver com inconsistência | Schema evolution sem reescrita |
| Planejar leitura sem listar milhares de arquivos | `LIST` no S3 (lento) | Metadados com estatísticas por arquivo |
| MERGE / UPDATE / DELETE (ex.: LGPD) | Não | Sim |

### 3.4 Iceberg V3
- **Ganhos:** deletion vectors (MERGE/DELETE mais baratos em merge-on-read), row lineage (rastrear
  a linha entre versões, útil para auditoria regulatória) e default values em colunas novas.
- **Dificuldade real:** exige Glue 5.1 / Iceberg ≥ 1.10. **O Athena ainda não lê tabelas V3**
  (erro "Cannot read unsupported version 3"). Se a contabilidade consulta via Athena, isso é
  bloqueante. Mitigações: manter a Gold de consumo em V2 até o suporte chegar, ou servir a
  consulta por Redshift/EMR. A migração V2 → V3 é um `ALTER TABLE`, mas **não tem volta**.
- **Local:** Spark 3.5.6 com `iceberg-spark-runtime-3.5_2.12:1.10.0`, as mesmas versões do Glue 5.1.

### 3.5 Particionamento por `dt_processamento`
- **Por quê:**
  - É a unidade de processamento e de reprocessamento: um lote equivale a uma partição, e a
    sobrescrita atômica do dia é exatamente a semântica de idempotência que se quer.
  - É a unidade de fechamento contábil.
  - É o filtro de praticamente toda leitura.
- **Por que não `dt_lancamento`:** lançamentos de dias diferentes chegam no mesmo lote
  (atrasados ou com data errada, como os 3.257 de D+2). Particionar por eles espalharia um lote
  por várias partições e quebraria a regra "reprocessar o lote = sobrescrever uma partição".
- **Por que não granularidade maior (ex.: agência):** cerca de 300 mi de linhas/dia dá entre 6 e
  10 GB/dia em Parquet zstd. Isso já rende arquivos de 256 MB por partição diária. Partição
  mais fina criaria arquivos pequenos (*small files problem*).
- **Em escala:** a Gold de contratos ganharia `bucket(N, id_contrato)` (docs/04).

### 3.6 Idempotência: INSERT OVERWRITE dinâmico × MERGE INTO

| | INSERT OVERWRITE dinâmico (`overwritePartitions`) | MERGE INTO |
|---|---|---|
| Uso aqui | **Todas as tabelas diárias** | Não usado |
| Semântica | "Esta é a verdade completa do dia D" | "Aplique estas mudanças por chave" |
| Rodar 2× o mesmo dia | Mesmo resultado, sem duplicar | Mesmo resultado, se a chave for confiável |
| Custo | Reescreve só a partição | Join com a tabela-alvo (mais caro) |
| Quando é o certo | Lote completo por partição (nosso caso) | Atualizações incrementais/CDC, correção pontual, upsert em tabela de estado |

**P4.1 (rodou duas vezes o mesmo dia):** a segunda execução substitui as partições de D em todas
as tabelas, cada uma num commit atômico. Não duplica nada, e o snapshot anterior continua
acessível por time travel. O comando `docker compose run --rm app reprocessar` demonstra isso.

**Premissa que sustenta isso: cada lote traz o dia inteiro.** A sobrescrita da partição só é
correta se o lote de D for completo. Se a origem mandar um complemento solto de D, a sobrescrita
apagaria o que veio antes. Por isso essa premissa precisa estar escrita no contrato de dados; se
não puder ser garantida, a Bronze passa a acumular os arquivos do dia (append por arquivo, com
deduplicação por arquivo de origem) e a decisão muda.

**MERGE INTO entraria:**
- se a origem passasse a mandar correções incrementais (CDC via DMS) em vez de lote completo;
- numa tabela "saldo atual" (estado corrente por contrato) mantida ao lado dos snapshots.

### 3.7 Saldo: snapshot diário completo
- **Por quê:** a pergunta regulatória é "qual o saldo de cada contrato na data X?", e o snapshot
  responde com um filtro de partição. Contratos sem movimento no dia são carregados de D-1
  (*carry forward*).
- **Custo:** cerca de 320 mi de linhas/dia (80 mi contas × 4 contratos), aproximadamente 5 a
  8 GB/dia, ou cerca de 10 a 15 TB em 5 anos. A alternativa mais barata está no docs/04.
- **Dependência sequencial:** D precisa de D-1. Por isso o job **falha** se faltar D-1 (não inventa
  saldo zero no meio da série) ou se faltar a Silver de algum dia do período.
- **Reprocessamento em cascata numa execução só.** Corrigir D exige recalcular D+1 até hoje. Fazer
  isso com um job por dia não cabe em janela nenhuma: corrigir um dia de 30 dias atrás seriam 30
  execuções em sequência, cerca de 30h. Por isso o cálculo da Gold é **por intervalo**:
  - movimento por contrato e por dia (agregação parcial);
  - grade contrato × data a partir do primeiro dia de cada contrato (carry forward);
  - `saldo_final = saldo_abertura + soma acumulada do movimento`, com uma window por contrato.

  A execução diária é o mesmo cálculo com um intervalo de um dia; **uma única implementação**. Há um
  teste que prova que três dias de uma vez dão exatamente o mesmo saldo que três execuções diárias,
  e a mesma prova foi feita com os dados reais (diferença zero). Os jobs emitem o aviso
  `reprocessamento_em_cascata` quando há dias posteriores ao intervalo.

### 3.8 Como sei que o saldo está correto (P2.4)
Antes de gravar qualquer tabela Gold, o job prova quatro coisas e **falha se alguma diferença for
diferente de zero**:
1. `Σ movimento_liquido (Gold) = Σ valor_assinado (Silver)`: nenhum lançamento perdido na agregação.
2. `Σ saldo_anterior (Gold) = Σ saldo_final (snapshot D-1)`: o carry forward não perdeu contrato.
3. `Σ saldo_final = Σ saldo_anterior + Σ movimento`: a equação do saldo fecha.
4. Por agência, `Bronze = Silver + Quarentena`: nenhuma linha some entre as camadas.

Além disso, há testes unitários da regra de sinal, do estorno, do carry forward e de cada regra
de qualidade. Em produção, somaria uma **reconciliação externa**: comparar o saldo da Gold com o
razão contábil do sistema de origem.

### 3.9 Broadcast join (P3.2)
- **Onde:** domínio COSIF (8 linhas) no join com as transações. A tabela pequena vai inteira para
  cada executor e a grande **não é embaralhada** (sem shuffle de 300 mi de linhas).
- **Quando atrapalha:**
  - se a tabela "pequena" crescer, ela pressiona a memória do driver (que coleta a tabela) e dos
    executores, e o resultado é OOM;
  - no snapshot de contratos (centenas de milhões de linhas), broadcast seria impossível. Ali o
    join é sort-merge, com AQE.
- O limite automático (`autoBroadcastJoinThreshold`, 10 MB) já cobriria esse caso. O
  `F.broadcast` explícito documenta a intenção e não depende de estatística.

### 3.10 Cache (P3.4)

| Onde | Por quê | Custo |
|---|---|---|
| Silver: resultado classificado (`MEMORY_AND_DISK`) | Consumido três vezes (métricas, válidos, quarentena). Sem cache, leitura + window + joins rodariam três vezes | Memória dos executores. O excedente vai para disco local em vez de ser recomputado |
| Gold: Silver do dia, snapshot anterior, snapshot novo | Usados pelas checagens e por várias saídas | Idem |
| Bronze: lote tipado | Contagem por dia e escrita | Idem |

**O cache tem custo:** materializar 300 mi de linhas ocupa memória que o shuffle também usa. Cache
sem reuso só piora o desempenho. Por isso cada um tem justificativa, e o da Silver é liberado
(`unpersist`) ao fim.

### 3.11 Skew (P3.3)
- **No arquivo:** a distribuição por conta é leve (máximo de 154 transações, mediana de 3). O
  maior skew é **artificial**: as 2.411 linhas sem `id_conta` formariam uma única chave nula.
  Elas vão para quarentena **antes** de qualquer agregação, então o problema não chega à Gold.
- **Em produção:** contas de grandes empresas e contas de liquidação concentram milhões de
  lançamentos. As defesas, em ordem:
  1. **Agregar antes de juntar.** Saldo é soma; o `groupBy` faz agregação parcial por partição
     (map-side combine), então mesmo uma conta enorme vira poucas linhas antes do shuffle.
  2. **AQE com `skewJoin.enabled`**, que divide automaticamente partições desbalanceadas em joins.
  3. **Salting** (chave + sufixo aleatório, agregação em dois estágios), só se 1 e 2 não bastarem.
     Adiciona complexidade, então só entra com evidência no Spark UI.

### 3.12 Unicidade histórica: contra os aprovados, numa janela de 30 dias
- **Contra os aprovados (Silver), não contra tudo que chegou (Bronze).** Um ID que só passou pela
  quarentena nunca entrou no saldo; se o produtor reenvia a correção num lote posterior, ela
  precisa ser aceita. A garantia que interessa ao negócio é outra e continua valendo: **cada
  `id_transacao` entra no saldo no máximo uma vez** (183.137 linhas, 183.137 IDs distintos).
- **Consequência:** a Silver de D depende das Silvers anteriores, então também é processada em
  ordem; num intervalo, os dias rodam em sequência dentro da mesma sessão Spark.
- **Janela:** "único globalmente" contra 15 anos (mais de 1 trilhão de IDs) não cabe no SLA. A
  janela captura o caso realista (reenvio e reprocessamento na origem).
- **Risco:** duplicata com mais de 30 dias passa. A alternativa sem esse risco (índice de IDs
  bucketizado) está no docs/04.

### 3.13 Circuit breaker de qualidade
- Rejeição acima de 20% bloqueia a publicação da Silver e falha o job com `LoteRejeitado`.
- Quarentena e métricas são gravadas **antes** de bloquear, porque são exatamente o que o time
  precisa para investigar.
- A Step Function distingue esse erro (não re-tenta, notifica a área de dados) de falha técnica
  (re-tenta uma vez).
- **Calibração:** 20% é ponto de partida. Com o histórico de `dq_metricas`, o limite pode passar a
  ser estatístico (ex.: média + 3 desvios por regra).

### 3.14 Orquestração: Step Functions
- **Por quê:**
  - integração nativa com Glue (`startJobRun.sync`), sem código para esperar o job;
  - retry e catch declarativos por etapa;
  - histórico visual de cada execução;
  - custo por transição (centavos por dia).
- **Gatilho por evento** (marcador `_SUCCESS` do lote via EventBridge) e não por horário fixo: o
  pipeline começa quando o dado está **completo**, não às 22h em ponto. A data vem do caminho do
  lote, **nunca do relógio**. Às 22h BRT o horário UTC da execução já é o dia seguinte.
- **Reprocessamento:** a mesma máquina aceita input manual
  `{"dt_processamento": "D", "dt_fim": "último dia", "reingerir": true|false}`.
- **Uma execução por vez (lock):** o `max_concurrent_runs` do Glue protege só o mesmo job. Duas
  execuções da Step Function (uma por evento e outra manual, por exemplo) poderiam gravar o mesmo
  dia a partir de snapshots diferentes. A primeira etapa grava um item no DynamoDB com
  `attribute_not_exists`; a segunda execução é recusada e notificada. O lock é liberado em todos os
  caminhos de saída, e a máquina tem timeout de 6h. Lock preso sem execução ativa (execução
  abortada manualmente) se resolve apagando o item, conforme runbook.
- **Alternativas:**
  - **Glue Workflows:** mais simples, porém com tratamento de erro pobre.
  - **MWAA (Airflow):** faz sentido com dezenas de pipelines e dependências entre domínios, mas
    tem custo fixo e operação maiores.

### 3.15 Retries e timeouts (P3.5, P4.3)
- **Retry no Glue = 0; retry na Step Function.** Um único ponto de controle. Retry nos dois
  multiplicaria tentativas (2 × 2 = 4) e esconderia falhas.
- **Timeouts:** Bronze 30 min, Silver 60, Gold 60 (cerca de 3x o tempo-alvo). Somam 2h30, dentro
  da janela de 4h, e deixam margem para uma reexecução antes das 06:00.
  Um reprocessamento longo (muitos dias) roda fora da janela noturna e pode precisar de timeout e
  workers maiores, que o `StartJobRun` permite sobrescrever por execução.
- **P4.3 (falha às 03:00):**
  1. A Step Function já re-tentou uma vez (falha técnica) ou parou de propósito (falha de dados).
  2. O alarme no SNS avisa o plantão.
  3. A pessoa corrige e dispara de novo com `{"dt_processamento": "D", "dt_fim": "D", "reingerir":
     false}`. Como tudo é idempotente, reexecutar é seguro, e as etapas já concluídas apenas
     reescrevem as mesmas partições. Se a falha atrasou mais de um dia, um único intervalo resolve.
  4. Com cerca de 1h de execução, há 3h de margem até as 06:00.
  5. Se não der tempo, o fechamento usa o último saldo publicado (D-1), com comunicação formal à
     contabilidade. Isso é decisão de negócio, registrada em runbook.

### 3.16 Logging e monitoramento (P4.4)
- **Logs:** uma linha JSON por evento (`job`, `run_id`, `dt_processamento`, `evento`, métricas),
  enviada ao CloudWatch Logs em tempo real (continuous logging). Consultável no Logs Insights,
  por exemplo: `filter evento = "dq_resumo" | stats max(pct_rejeitado) by dt_processamento`.
- **Métricas:**
  - Glue: observability metrics (skew, uso de memória, spill);
  - Spark UI histórico gravado no S3;
  - `silver.dq_metricas`, uma tabela consultável com a tendência de qualidade por regra.
- **Alarmes:** execução falha → SNS. Notificações distintas para lote rejeitado e falha técnica.

### 3.17 Glue Data Catalog, local e na AWS (P4.5)
- **Na AWS:** o catálogo Iceberg é o `GlueCatalog`. Cada camada é um database (`bronze`, `silver`,
  `gold`, `ref`), criado pelo Terraform, e o Spark registra e atualiza as tabelas. O ponteiro
  para o metadado Iceberg atual fica no Glue, o que deixa as tabelas visíveis para Athena,
  Redshift Spectrum, EMR e Lake Formation (permissões por coluna e linha).
- **Não usei Crawler, de propósito.** Crawler infere schema olhando arquivos. Aqui o schema é
  definido pelo contrato e as tabelas são Iceberg, que se registram sozinhas no catálogo.
  Crawler serviria para descobrir dados de origem sem contrato (ex.: arquivos na landing).
- **Local:** o mesmo nome de catálogo (`lake`) aponta para um `HadoopCatalog` em disco. Só muda
  a configuração em `runtime.py`; o SQL dos jobs é igual.

## 4. Escala para a volumetria de produção (P3.1)

| Grandeza | Estimativa |
|---|---|
| Transações/dia | ~300 mi |
| Tamanho em CSV (~157 bytes/linha, medido no arquivo) | ~47 GB/dia |
| Em Parquet zstd (34 bytes/linha, medido) | ~10 GB/dia |
| Snapshot de contratos | ~320 mi linhas/dia, ~5 a 8 GB/dia |
| Retenção do snapshot em 5 anos | ~10 a 15 TB |

**Dimensionamento inicial** (G.2X = 8 vCPU, 32 GB; auto scaling com o valor como teto):

| Job | Workers (máx.) | Racional |
|---|---|---|
| Bronze | 8 | Leitura e escrita, sem shuffle pesado |
| Silver | 17 | Window por `id_transacao` + semi-join com 30 dias de IDs aprovados: o maior custo |
| Gold | 9 | Join da grade de contratos (320 mi) com o movimento agregado + window por contrato |

Esses números são **ponto de partida**. O método para fechar o dimensionamento:
1. Rodar com 10%, 50% e 100% do volume.
2. Olhar no Spark UI o tempo por stage, o spill e o skew.
3. Ajustar workers e `spark.sql.shuffle.partitions`. O valor inicial fica alto (cerca de 2 a 3 ×
   o total de cores) e o AQE faz o coalesce.

O que torna o SLA alcançável:
- Nenhuma UDF Python.
- Um shuffle principal por chave em cada job (Silver: 2 por `id_transacao`, co-particionados;
  Gold: por `id_contrato`), visível em `docker compose run --rm app plano`.
- Broadcast do domínio COSIF.
- Agregação parcial antes do join da Gold.
- Leitura só da partição do dia (pruning do Iceberg).
- Escrita com distribuição por hash na partição, gerando arquivos de 256 MB e evitando small files.

**Custo, calculado e não estimado de cabeça:** `scripts/dimensionamento.py` parte de vazão medida
em benchmark e chega a 8 / 17 / 9 workers G.2X, cerca de 20 DPU-hora e US$ 9 por dia (US$ 0,44 por
DPU-hora, us-east-1). Detalhe no docs/05.

## 5. Segurança e governança
- **Criptografia:** S3 com SSE-KMS (chave própria com rotação), versionamento e bloqueio de
  acesso público.
- **IAM:** papel do Glue com acesso apenas aos buckets do projeto.
- **Classificação** "Confidencial, dados regulatórios" nas tags. O próximo passo é o Lake
  Formation, com permissão por coluna e linha (ex.: agência só vê sua reconciliação).
- **Linhagem:** `_arquivo_origem` e `_run_id` em todas as camadas, mais os snapshots do Iceberg.
- **Regulação:** dado bancário em nuvem segue a Resolução CMN 4.893/2021 (segurança cibernética e
  contratação de processamento em nuvem) e o sigilo bancário. Daí a região `sa-east-1`, a chave KMS
  própria, o bucket privado e a trilha de auditoria.
- **Dinheiro nunca em ponto flutuante:** valores em `DECIMAL(18,2)` e somas em `DECIMAL(20,2)`,
  para não perder centavos nem estourar ao agregar milhões de linhas.

## 6. Testes

- **Unitários:** cada regra de DQ, regra de sinal, estorno, carry forward, conservação.
- **Equivalência:** backfill de três dias = três execuções diárias (sintético e dados reais).
- **Integração dos jobs:** o `main()` real dos três jobs com armazenamento simulado em Parquet:
  pipeline diário, cascata, correção reenviada, circuit breaker e recusa de lacuna. Foi esse tipo de
  teste que pegou um bug que os unitários não pegavam (`orderBy(1)`, aceito em SQL e recusado na
  API de DataFrame). O caminho com Iceberg real é exercitado pelo `docker compose run --rm app tudo`.
