# Melhorias de Arquitetura (o que eu faria com mais tempo e em produção)

A entrega segue a orientação "simples, exatamente o pedido e bem explicado". Abaixo está o que
viria em seguida, ordenado por impacto no risco do fechamento contábil.

## Já incorporado nesta entrega (revisão sênior)

Itens que surgiram na revisão da primeira versão e já estão implementados e testados:

- **Unicidade contra os aprovados:** correção reenviada num lote posterior não é mais barrada
  como duplicada.
- **Reprocessamento em cascata numa execução:** Silver e Gold aceitam `--dt_fim`; a Gold calcula
  o intervalo inteiro de uma vez, com prova de equivalência ao dia a dia.
- **Lock de concorrência:** uma execução do pipeline por vez (DynamoDB na Step Function).
- **Teste de integração dos jobs:** o `main()` real dos três jobs, ponta a ponta, também no CI
  (GitHub Actions).
- **Publicação atômica:** manifesto com o snapshot das 4 tabelas Gold, gravado por último
  (ADR-006). O WAP com branches continua como evolução.
- **Deduplicação por hash SHA-256:** cópia exata (uma segue) separada de conflito (todas retidas).
- **Ingestão robusta:** cabeçalho fora do contrato e Parquet sem coluna falham; linha malformada
  vai para a quarentena (R09); schema drift gera alerta.
- **Dimensionamento e custo com números medidos** (`scripts/dimensionamento.py`, ADR-009).
- **ADRs** para as 9 decisões principais e o ruleset equivalente em DQDL.

## Diagnóstico

A solução entregue é correta e idempotente, mas a confiança no número depende só do próprio
pipeline: ele prova que é coerente consigo mesmo, não que bate com a origem. A evolução responde
a três perguntas:

1. **Dá para barrar o erro antes de ele chegar?** Contrato de dados executável, arquivo de
   controle, DMS se a origem for banco.
2. **Dá para garantir que a contabilidade nunca vê um número não auditado?** Write-Audit-Publish,
   dimensão de contratos, conciliação com o razão.
3. **Dá para escalar e operar por 15 anos sem o custo explodir?** Saldo atual por MERGE com tags
   de fechamento, índice global de IDs, manutenção do Iceberg, Lake Formation, CI/CD.

## Resumo para a apresentação (as 3 que eu defenderia primeiro)

1. **Write-Audit-Publish com branches do Iceberg.** O dia só é publicado depois de auditado.
   Hoje as checagens rodam antes da escrita, mas as quatro tabelas Gold são commits separados.
2. **Qualidade na origem (contrato de dados executável + arquivo de controle).** A maior parte
   dos erros encontrados seria barrada antes de chegar, e o saldo passaria a ser conciliado com
   o razão contábil, não só consigo mesmo.
3. **Saldo atual por MERGE + time travel no lugar do snapshot completo diário.** Reduz o
   armazenamento de cerca de 10 a 15 TB em 5 anos para uma fração, usando os deletion vectors
   do Iceberg V3.

## Arquitetura evoluída

![Arquitetura evoluída](img/arquitetura_evoluida.png)

Arquivos: `img/arquitetura_evoluida.png` e `img/arquitetura_evoluida.svg`. Versão Mermaid editável:

```mermaid
flowchart LR
    subgraph Origem["Produtor (Squad Contábil)"]
        CT[Contrato de dados em YAML<br/>validado no CI do produtor]
        SRC[Lote diário + arquivo de controle<br/>qtd e somas por agência/COSIF]
    end
    subgraph Ingestao["Ingestão"]
        DMS[DMS/CDC<br/>se a origem for banco]
        LND[S3 landing]
    end
    subgraph Proc["Processamento (Glue 5.1 ou EMR Serverless)"]
        BR[Bronze<br/>+ checagem de control totals]
        SV[Silver<br/>Glue Data Quality DQDL<br/>limite estatístico]
        IDX[(Índice global de<br/>id_transacao<br/>bucket 512)]
        GD[Gold em branch Iceberg<br/>audit → publish]
    end
    subgraph Gold["Gold publicada"]
        ATUAL[(saldo_contrato_atual<br/>MERGE + deletion vectors)]
        TAG[Tags de fechamento<br/>fechamento-AAAA-MM-DD]
        DIM[(dim_contrato SCD2)]
    end
    subgraph Gov["Governança e operação"]
        LF[Lake Formation<br/>coluna/linha]
        MNT[Manutenção Iceberg<br/>compactação, expiração]
        SLA[Checagem de SLA 05:00<br/>EventBridge Scheduler]
        CICD[CI/CD + teste de integração]
    end

    CT -.valida.-> SRC
    SRC --> LND
    DMS --> LND
    LND --> BR --> SV
    SV <--> IDX
    SV --> GD
    DIM --> GD
    GD -->|fast-forward após auditoria| ATUAL
    ATUAL --> TAG
    Gold -.-> LF
    Gold -.-> MNT
```

O que muda em relação à entrega, ponto a ponto, está detalhado abaixo.

## Prioridade 1: correção e confiança no número

**1. Reconciliação externa com o razão contábil**
- Hoje as checagens provam que o pipeline é internamente consistente, mas não que o saldo bate
  com o sistema de origem.
- Próximo passo: o produtor envia, junto com o lote, um arquivo de controle (quantidade de
  registros e soma por agência e por COSIF).
- A Bronze compara com esse controle antes de seguir. É a prática padrão de *control totals*
  em bancos.

**2. Dimensão de contratos (cadastro mestre)**
- Tipo de contrato e agência deveriam vir de um cadastro (SCD tipo 2), não do lançamento.
- Isso resolve a divergência de atributos encontrada no arquivo (docs/02) e permite validar o
  lançamento contra o contrato: lançamento em contrato inexistente ou encerrado vira regra de DQ.

**3. Carga de saldo de abertura**
- Substituir a premissa de "abertura zero" por um snapshot inicial vindo do sistema legado,
  carregado como D0-1.

**4. Write-Audit-Publish com branches do Iceberg**
- Hoje a atomicidade de leitura é garantida pelo manifesto de publicação (ADR-006): o consumidor lê
  as 4 tabelas no snapshot registrado.
- Evolução: a Gold grava num *branch* do Iceberg, a auditoria roda sobre o branch e só então um
  *fast-forward* publica no `main`. O consumidor que lê direto a tabela, sem o manifesto, também
  passa a ver só dado auditado.

## Prioridade 2: escala e custo

**5. Unicidade realmente global, sem janela (e mais barata)**
- A calculadora mostra que o lookback de 30 dias lê 9 bilhões de IDs por dia e domina o custo da
  Silver (17 dos 34 workers).
- Manter uma tabela Iceberg só de `id_transacao`, particionada por `bucket(512, id_transacao)`.
- A checagem do lote vira um join bucket a bucket (storage-partitioned join, sem shuffle da
  tabela grande), seguido de um append dos IDs novos.
- O custo passa a crescer com o lote, não com o histórico.

**6. Snapshot de saldo mais barato**
- O snapshot completo diário custa cerca de 10 a 15 TB em 5 anos, e a maioria das linhas se
  repete (contrato sem movimento).
- Alternativa:
  - `saldo_contrato_atual`, uma tabela de estado atualizada por **MERGE INTO** só com os
    contratos movimentados;
  - mais uma tabela de movimentos diários;
  - o "saldo na data X" é obtido pelo snapshot do Iceberg daquela data (time travel com tag
    `fechamento-AAAA-MM-DD`) ou pela soma de movimentos.
- O MERGE fica barato com deletion vectors do V3. Trade-off: consulta histórica um pouco mais
  cara, armazenamento bem menor.

**7. Layout físico da Gold**
- `bucket(N, id_contrato)` no snapshot de contratos: joins D-1 × D sem shuffle (storage-partitioned
  join) e leitura por contrato mais rápida.
- Ordenação por `id_conta` na tabela de contas (já aplicada).

**8. Manutenção de tabelas Iceberg**
- Job diário (fora da janela crítica) com `rewrite_data_files` (compactação),
  `expire_snapshots` (respeitando a retenção regulatória de auditoria) e `remove_orphan_files`.
- Alternativa: a otimização automática do Glue Data Catalog para Iceberg.
- **Atenção:** o lifecycle do S3 para Glacier não deve mover arquivos que o Iceberg ainda
  referencia em partições ativas. Para o "cold" de 10 anos, o caminho mais seguro é exportar
  partições antigas para uma tabela de arquivo e então aplicar o lifecycle nela.

**9. EMR Serverless para a Gold, se o custo do Glue pesar**
- Com volume alto e constante, o EMR costuma sair mais barato por vCPU-hora e dá mais controle
  de tuning. O código não muda, porque é o mesmo Spark e o mesmo Iceberg.

## Prioridade 3: operação e governança

**10. Alarme de SLA em risco**
- Um EventBridge Scheduler às 05:00 BRT consulta se já houve sucesso para D. Se não houve,
  aciona o plantão.
- É diferente do alarme de falha: pega também o pipeline que **não começou** (lote não chegou).

**11. DQ declarativa e versionada**
- Migrar as regras para um framework declarativo (AWS Glue Data Quality com DQDL, ou Deequ),
  com as regras versionadas junto ao contrato de dados.
- O owner do domínio passa a revisar as regras num formato legível, e o limite do circuit
  breaker passa a ser estatístico, com base no histórico de `dq_metricas`.

**12. Contrato de dados executável**
- Schema e regras em YAML, versionados no repositório do produtor e validados no CI dele, antes
  de o dado chegar aqui. É o shift-left da qualidade: a maior parte dos erros encontrados (COSIF
  `9.9.9.99.9`, data D+2, valor negativo) seria barrada na origem.

**13. CI/CD**
- Pipeline com lint, testes unitários (já existentes), `terraform plan` e deploy por ambiente
  (dev, hml, prd).
- Teste de integração rodando o pipeline completo com a amostra do desafio e comparando com os
  números esperados do README.

**14. Lake Formation**
- Permissão por coluna e linha (ex.: agência só vê sua reconciliação).
- Tags de classificação LGPD e acesso a dado regulatório auditado via CloudTrail.

**15. Registros sem `dt_processamento`**
- Hoje ficam na partição nula da Bronze, com alerta no log.
- O ideal é uma tabela de quarentena de ingestão própria, com contagem incluída na
  reconciliação.

**16. Separar falha de dados de falha técnica por código de erro**
- Hoje a Step Function identifica `LoteRejeitado` pelo texto da causa.
- Mais robusto: o job grava o status num item do DynamoDB (ou na tabela de controle), e a
  Step Function decide com base nele.
