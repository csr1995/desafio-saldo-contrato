"""Gold: saldos e visões contábeis do dia de referência.

Saldo é ACUMULADO (é o que a contabilidade fecha), não o movimento do dia:
    saldo_final(D) = saldo_final(D-1) + movimento_liquido(D)
Contrato sem lançamento em D continua no snapshot com o saldo de D-1 (carry forward),
senão o "saldo por contrato na data" ficaria incompleto.

Premissas de sinal e de saldo inicial: ver config.py e docs/03.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from saldo_contrato.config import CONTRATOS_JUROS_CREDOR, SINAL_POR_LANCAMENTO

DEC = "decimal(20,2)"


def com_valor_assinado(silver):
    sinal = F.when(
        F.col("tipo_lancamento") == "JUROS",
        F.when(F.col("tipo_contrato").isin(CONTRATOS_JUROS_CREDOR), F.lit(1)).otherwise(F.lit(-1)),
    )
    for tipo, s in SINAL_POR_LANCAMENTO.items():
        sinal = sinal.when(F.col("tipo_lancamento") == tipo, F.lit(s))
    sinal = F.when(F.col("flag_estorno"), -sinal).otherwise(sinal)
    return silver.withColumn("valor_assinado", (F.col("valor_lancamento") * sinal).cast(DEC))


def _soma(expr):
    return F.coalesce(F.sum(expr), F.lit(0)).cast(DEC)


def saldo_contrato(silver_periodo, snapshot_anterior, datas, run_id):
    """Snapshot de saldo por contrato para cada data do período (um dia ou um intervalo).

    Uma única implementação serve à execução diária (período de 1 dia) e ao reprocessamento
    em cascata (backfill). Corrigir um dia de 30 dias atrás vira UMA execução, e não 30 jobs
    em sequência, que não caberiam em nenhuma janela.

    Como funciona:
      1. movimento por contrato e por dia (agregação parcial antes de qualquer join);
      2. grade contrato x data, a partir do primeiro dia em que o contrato existe
         (carry forward: contrato sem movimento no dia continua no snapshot);
      3. saldo_final = saldo_abertura + soma acumulada do movimento (window por contrato);
      4. atributos descritivos = os do último lançamento conhecido até a data.

    snapshot_anterior  saldo de D-1 (data anterior ao primeiro dia do período); vazio = abertura zero
    datas              lista de datetime.date, contígua e ordenada
    """
    spark = silver_periodo.sparkSession
    ordem = F.struct("dt_lancamento", "id_transacao")
    movimento = (
        com_valor_assinado(silver_periodo)
        .groupBy("id_contrato", F.col("dt_processamento").alias("dt_referencia"))
        .agg(
            F.max_by("id_conta", ordem).alias("m_id_conta"),
            F.max_by("cod_agencia", ordem).alias("m_cod_agencia"),
            F.max_by("tipo_contrato", ordem).alias("m_tipo_contrato"),
            (F.countDistinct("tipo_contrato") > 1).alias("m_tipo_variou_no_dia"),
            _soma(F.when(F.col("valor_assinado") > 0, F.col("valor_assinado"))).alias("total_creditos"),
            _soma(F.when(F.col("valor_assinado") < 0, -F.col("valor_assinado"))).alias("total_debitos"),
            _soma("valor_assinado").alias("movimento_liquido"),
            F.count(F.lit(1)).alias("qtd_lancamentos"),
        )
    )
    abertura = snapshot_anterior.select(
        "id_contrato",
        F.col("id_conta").alias("a_id_conta"),
        F.col("cod_agencia").alias("a_cod_agencia"),
        F.col("tipo_contrato").alias("a_tipo_contrato"),
        F.col("saldo_final").cast(DEC).alias("saldo_abertura"),
    )

    # Primeiro dia de cada contrato no período: o 1º dia para quem já tinha saldo; senão, o 1º movimento.
    primeiro_dia = F.lit(datas[0]).cast("date")
    contratos = (
        movimento.groupBy("id_contrato").agg(F.min("dt_referencia").alias("dt_primeiro_mov"))
        .join(abertura.select("id_contrato", F.lit(True).alias("_tem_abertura")), "id_contrato", "full_outer")
        .select("id_contrato",
                F.when(F.col("_tem_abertura"), primeiro_dia).otherwise(F.col("dt_primeiro_mov")).alias("dt_inicio"))
    )
    calendario = spark.createDataFrame([(d,) for d in datas], "dt_referencia date")
    grade = contratos.crossJoin(F.broadcast(calendario)).where(F.col("dt_referencia") >= F.col("dt_inicio"))

    zero = F.lit(0).cast(DEC)
    w = Window.partitionBy("id_contrato").orderBy("dt_referencia")
    w_acum = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w_ant = w.rowsBetween(Window.unboundedPreceding, -1)

    def ultimo(col_mov, col_abertura, janela):
        return F.coalesce(F.last(col_mov, ignorenulls=True).over(janela), F.col(col_abertura))

    base = (
        grade.join(movimento, ["id_contrato", "dt_referencia"], "left")
        .join(abertura, "id_contrato", "left")
        .withColumn("_mov", F.coalesce("movimento_liquido", zero))
        .withColumn("_acum", F.sum("_mov").over(w_acum))
        .withColumn("_tipo_anterior", ultimo("m_tipo_contrato", "a_tipo_contrato", w_ant))
    )
    return base.select(
        "dt_referencia",
        "id_contrato",
        ultimo("m_id_conta", "a_id_conta", w_acum).alias("id_conta"),
        ultimo("m_cod_agencia", "a_cod_agencia", w_acum).alias("cod_agencia"),
        ultimo("m_tipo_contrato", "a_tipo_contrato", w_acum).alias("tipo_contrato"),
        (F.coalesce("saldo_abertura", zero) + F.col("_acum") - F.col("_mov")).cast(DEC).alias("saldo_anterior"),
        F.coalesce("total_creditos", zero).alias("total_creditos"),
        F.coalesce("total_debitos", zero).alias("total_debitos"),
        F.col("_mov").cast(DEC).alias("movimento_liquido"),
        (F.coalesce("saldo_abertura", zero) + F.col("_acum")).cast(DEC).alias("saldo_final"),
        F.coalesce("qtd_lancamentos", F.lit(0)).cast("long").alias("qtd_lancamentos"),
        (
            F.coalesce("m_tipo_variou_no_dia", F.lit(False))
            | (F.col("_tipo_anterior").isNotNull() & F.col("m_tipo_contrato").isNotNull()
               & (F.col("_tipo_anterior") != F.col("m_tipo_contrato")))
        ).alias("alerta_tipo_contrato_divergente"),
        F.lit(run_id).alias("_run_id"),
    )


def saldo_conta(snapshot_contrato):
    return snapshot_contrato.groupBy("dt_referencia", "id_conta").agg(
        _soma("saldo_final").alias("saldo_consolidado"),
        _soma("total_creditos").alias("total_creditos"),
        _soma("total_debitos").alias("total_debitos"),
        _soma("movimento_liquido").alias("movimento_liquido"),
        F.count(F.lit(1)).alias("qtd_contratos"),
        F.sum(F.when(F.col("qtd_lancamentos") > 0, 1).otherwise(0)).cast("long").alias("qtd_contratos_movimentados"),
        F.first("_run_id").alias("_run_id"),
    )


def classificacao_cosif(silver_dia, run_id):
    mov = com_valor_assinado(silver_dia)
    return (
        mov.groupBy(
            F.col("dt_processamento").alias("dt_referencia"),
            "tipo_contrato", "cod_cosif", "cosif_descricao", "cosif_natureza", "cosif_tipo_contrato",
        )
        .agg(
            F.count(F.lit(1)).alias("qtd_lancamentos"),
            F.sum(F.when(F.col("flag_estorno"), 1).otherwise(0)).cast("long").alias("qtd_estornos"),
            _soma("valor_lancamento").alias("valor_bruto"),
            _soma("valor_assinado").alias("valor_liquido"),
        )
        .withColumn("cosif_compativel_com_contrato", F.col("cosif_tipo_contrato") == F.col("tipo_contrato"))
        .withColumn("_run_id", F.lit(run_id))
    )


def reconciliacao_agencia(silver_periodo, quarentena_periodo, bronze_periodo, run_id):
    """Débitos x créditos por agência e por dia + conservação Bronze = Silver + Quarentena."""
    chave = [F.col("dt_processamento").alias("dt_referencia"),
             F.coalesce(F.col("cod_agencia"), F.lit("SEM_AGENCIA")).alias("cod_agencia")]

    s = com_valor_assinado(silver_periodo).groupBy(*chave).agg(
        F.count(F.lit(1)).alias("qtd_silver"),
        _soma(F.when(F.col("valor_assinado") > 0, F.col("valor_assinado"))).alias("total_creditos"),
        _soma(F.when(F.col("valor_assinado") < 0, -F.col("valor_assinado"))).alias("total_debitos"),
    )
    q = quarentena_periodo.groupBy(*chave).agg(
        F.count(F.lit(1)).alias("qtd_quarentena"),
        _soma("valor_lancamento").alias("valor_bruto_quarentena"),
    )
    b = bronze_periodo.groupBy(*chave).agg(F.count(F.lit(1)).alias("qtd_bronze"))

    k = ["dt_referencia", "cod_agencia"]
    zero = F.lit(0).cast(DEC)
    return (
        b.join(s, k, "full_outer").join(q, k, "full_outer")
        .select(
            "dt_referencia",
            "cod_agencia",
            F.coalesce("qtd_bronze", F.lit(0)).cast("long").alias("qtd_bronze"),
            F.coalesce("qtd_silver", F.lit(0)).cast("long").alias("qtd_silver"),
            F.coalesce("qtd_quarentena", F.lit(0)).cast("long").alias("qtd_quarentena"),
            F.coalesce("total_creditos", zero).alias("total_creditos"),
            F.coalesce("total_debitos", zero).alias("total_debitos"),
            (F.coalesce("total_creditos", zero) - F.coalesce("total_debitos", zero)).cast(DEC).alias("movimento_liquido"),
            F.coalesce("valor_bruto_quarentena", zero).alias("valor_bruto_quarentena"),
        )
        .withColumn("conservacao_ok", F.col("qtd_bronze") == F.col("qtd_silver") + F.col("qtd_quarentena"))
        .withColumn("_run_id", F.lit(run_id))
    )


def checar_integridade(silver_periodo, snapshot_anterior, snapshot_periodo):
    """Provas de correção do saldo, por data. Retorna uma linha por data; qualquer diferença != 0 falha o job.

    dif_movimento       Σ movimento Gold - Σ valor assinado Silver  (nenhum lançamento perdido)
    dif_saldo_anterior  Σ saldo_anterior(D) - Σ saldo_final(D-1)    (carry forward não perdeu contrato)
    dif_equacao_saldo   Σ saldo_final - (Σ saldo_anterior + Σ movimento)
    """
    mov_silver = {r[0]: r[1] for r in com_valor_assinado(silver_periodo)
                  .groupBy("dt_processamento").agg(_soma("valor_assinado")).collect()}
    por_data = sorted(
        snapshot_periodo.groupBy("dt_referencia")
        .agg(_soma("movimento_liquido"), _soma("saldo_final"), _soma("saldo_anterior")).collect()
    )
    saldo_final_ant = snapshot_anterior.agg(_soma("saldo_final")).first()[0]
    resultado = []
    for dt, mov, final, anterior in por_data:
        esperado_mov = mov_silver.get(dt, 0)
        resultado.append({
            "dt_referencia": str(dt),
            "movimento_gold": mov,
            "dif_movimento": mov - esperado_mov,
            "dif_saldo_anterior": anterior - saldo_final_ant,
            "dif_equacao_saldo": final - (anterior + mov),
            "saldo_final": final,
        })
        saldo_final_ant = final
    return resultado


def manifesto_publicacao(spark, datas, snapshots, run_id):
    """Uma linha por data publicada, com o snapshot de cada tabela Gold naquele commit.

    Quem consome lê a última linha da data e consulta cada tabela com VERSION AS OF o snapshot
    registrado: vê as 4 tabelas exatamente como foram publicadas juntas, mesmo que um
    reprocessamento esteja gravando naquele momento. Linha só existe se as 4 escritas terminaram.
    """
    linhas = [(d, run_id, {k.rsplit(".", 1)[1]: v for k, v in snapshots.items()}) for d in datas]
    schema = "dt_referencia date, _run_id string, snapshots map<string,bigint>"
    return (spark.createDataFrame(linhas, schema)
            .withColumn("status", F.lit("PUBLICADO"))
            .withColumn("dt_publicacao", F.current_timestamp()))
