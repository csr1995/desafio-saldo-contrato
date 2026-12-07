# Guia do código

Para quem precisa navegar no código ao vivo e explicar trechos linha a linha. A regra de ouro:
`transforms/` tem só lógica pura (DataFrame entra, DataFrame sai, testável sem infraestrutura);
`jobs/` cuida de argumentos, leitura, ordem das escritas, checagens e logs.

## 1. Mapa

| Arquivo | Responsabilidade | Função-chave |
|---|---|---|
| `src/saldo_contrato/config.py` | Nomes de tabela, regra de sinal, limites de DQ | `SINAL_POR_LANCAMENTO`, `LIMITE_REJEICAO_PCT` |
| `src/saldo_contrato/runtime.py` | SparkSession local × Glue, argumentos | `criar_spark` |
| `src/saldo_contrato/io.py` | Escrita idempotente, append, snapshot | `gravar_particoes`, `snapshot_atual` |
| `src/saldo_contrato/transforms/bronze.py` | Leitura CSV/Parquet, tipagem, hash | `ler_csv`, `tipar_transacoes` |
| `src/saldo_contrato/transforms/silver.py` | Regras de DQ, separação, métricas | `classificar`, `separar`, `metricas` |
| `src/saldo_contrato/transforms/gold.py` | Sinal, saldo, visões, integridade, manifesto | `com_valor_assinado`, `saldo_contrato`, `checar_integridade` |
| `jobs/silver_qualidade.py` | Laço por dia, circuit breaker | `processar_dia` |
| `jobs/gold_saldos.py` | Abertura, checagens antes de gravar, publicação | `main` |

## 2. `classificar` (Silver), bloco a bloco

1. **Duas windows por `id_transacao`.**
    - `_qtd_mesmo_id`: quantas vezes o ID aparece no lote.
    - `_qtd_versoes`: quantos conteúdos diferentes (`size(collect_set(_hash_registro))`). Não se usa
      `countDistinct`, que não roda em window.
    - `_ordem_copia`: `row_number` determinístico (ordem por arquivo e hash) para escolher qual cópia
      exata segue.
    - ID nulo recebe 1 nos três: senão todos os nulos virariam "duplicados" entre si.
    - Por que window e não `groupBy` + join: o mesmo shuffle, uma leitura a menos.
2. **Left join com os IDs aprovados nos dias anteriores** (`_id_ja_aprovado`). `distinct()` antes,
   para o join não multiplicar linhas.
3. **Broadcast join com o domínio COSIF.** Traz descrição, natureza e o tipo de contrato associado, e
   marca `_cosif_existe`. Left join: COSIF inexistente não some, vira R07.
4. **`dq_campos_nulos`:** campos obrigatórios nulos, excluindo os que estão nulos por erro de
   conversão (esses já são R02; não contar duas vezes).
5. **`dq_motivos`:** um `when` por regra dentro de um array; `filter` tira os nulos. Array vazio =
   registro válido. Uma linha pode ter vários motivos.
6. **`dq_alertas`:** mesma técnica, mas não bloqueiam (A01 COSIF de outro tipo, A02 conta x contrato).
7. **Drop das colunas técnicas** usadas só no cálculo.

Depois, `separar` divide por `size(dq_motivos) == 0` e `metricas` explode motivos e alertas para
contar por regra.

## 3. O circuit breaker (o "gate" de fechamento)

Em `jobs/silver_qualidade.py`, `processar_dia`:

```
total     = registros do lote
pct_rej   = quarentena / total x 100
grava quarentena e métricas         <- sempre, para investigar
se pct_rej > limite: LoteRejeitado  <- Silver do dia NÃO é publicada
senão: grava a Silver
```

- O limite vem do argumento `--limite_rejeicao_pct` (padrão 20, em `config.py`).
- Lote vazio também é `LoteRejeitado`.
- A Step Function reconhece `LoteRejeitado` e não re-tenta: o dado não muda numa nova tentativa.
- Demonstração: `docker compose run --rm app breaker`.
- Racional do 20% e evolução para limite estatístico: [ADR-004](adr/ADR-004-quarentena-e-circuit-breaker.md).

## 4. Convenção de sinal (`com_valor_assinado`) e por que ela é assim

O valor vem sempre positivo; o sinal sai do tipo de lançamento, do ponto de vista do **saldo do
cliente no contrato**:

| Lançamento | Sinal | Racional |
|---|---|---|
| CREDITO | + | Entra dinheiro no contrato |
| DEBITO | − | Sai dinheiro |
| TARIFA | − | Cobrança do banco ao cliente |
| IOF | − | Imposto retido do cliente |
| JUROS em POUP, CDB, LCI | + | Rendimento de aplicação |
| JUROS em CC, CONSORCIO, SEGURO | − | Encargo (cheque especial, atraso) |
| Qualquer um com `flag_estorno = true` | invertido | Estorno anula o lançamento original, que continua no histórico |

**Impactos que se deve saber explicar:**
- JUROS é o único tipo cujo sinal depende do produto. Errar isso inverte o saldo de todo investimento.
- Estorno com valor positivo e flag (e não valor negativo) evita inverter duas vezes: por isso valor
  negativo é erro (R05), e nenhum estorno do arquivo veio negativo.
- É a visão do cliente, não a das partidas dobradas do banco. Na contabilidade do banco, cada
  lançamento tem débito e crédito, e o efeito depende da natureza da conta COSIF (ativo, passivo,
  receita). Esse modelo exigiria o plano de contas completo, que o domínio de 8 códigos não traz.
- Mudar a premissa é um diff no `config.py`, coberto pelo teste `test_regra_de_sinal`.

## 5. Classificação COSIF: o racional

- A Gold agrupa por **tipo de contrato da transação** e **COSIF informado na transação**, com
  descrição e natureza do domínio, mais a coluna `cosif_compativel_com_contrato`.
- Não se reclassifica pelo `tipo_contrato_associado` do domínio: o COSIF define em que conta do
  balanço o valor cai, e trocá-lo seria uma decisão contábil, não de engenharia.
- Cerca de 82% das transações usam COSIF de outro tipo de contrato (alerta A01). É alto demais para
  ser erro pontual: ou o domínio está incompleto, ou a classificação na origem está errada. É a
  primeira pergunta ao owner (docs/02).

## 6. `saldo_contrato` (Gold), bloco a bloco

1. **Movimento por contrato e dia:** `groupBy(id_contrato, dt)` com créditos, débitos, líquido,
   quantidade e atributos do último lançamento (`max_by` por `(dt_lancamento, id_transacao)`,
   determinístico).
2. **Abertura:** o snapshot de D-1 (ou vazio, na primeira carga).
3. **Primeiro dia de cada contrato:** o primeiro dia do período para quem já tinha saldo; senão, o
   dia do primeiro movimento. Evita criar contrato antes de ele existir.
4. **Grade contrato × data:** `crossJoin` com o calendário do período (broadcast), filtrada a partir
   do primeiro dia. É o *carry forward*: contrato sem movimento continua no snapshot.
5. **Soma acumulada:** `sum(_mov)` numa window por contrato ordenada por data.
   `saldo_final = abertura + acumulado`; `saldo_anterior = saldo_final - movimento do dia`.
6. **Atributos:** `last(..., ignorenulls)` sobre a mesma window, caindo para os da abertura.
7. **Alerta** se o tipo do contrato mudou no dia ou em relação ao dia anterior.

`checar_integridade` prova, por data, três diferenças iguais a zero (movimento Gold = Silver; saldo
anterior = saldo final do dia anterior; equação do saldo). O job ainda confere Bronze = Silver +
Quarentena por agência. Tudo isso antes da primeira escrita.

## 7. Onde está cada coisa que a banca costuma pedir

| Pergunta | Arquivo |
|---|---|
| "Mostre o broadcast" | `transforms/silver.py` (`F.broadcast`) e `docker compose run --rm app plano` |
| "Mostre o cache" | `jobs/silver_qualidade.py` (`persist(MEMORY_AND_DISK)`) |
| "Onde é idempotente?" | `io.py` (`overwritePartitions`) |
| "Onde está a dedup?" | `transforms/bronze.py` (hash) e `transforms/silver.py` (R03, R04, R10) |
| "Onde está a atomicidade?" | `jobs/gold_saldos.py` (checagens antes, manifesto por último) |
| "Onde estão os workers?" | `infra/terraform/variables.tf` e `scripts/dimensionamento.py` |
| "Onde está o lock?" | `infra/stepfunctions/pipeline_saldo.asl.json` (`AdquirirLock`) |
| "Onde estão as ADRs?" | `docs/adr/` |
