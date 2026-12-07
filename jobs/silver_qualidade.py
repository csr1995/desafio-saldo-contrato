"""Job Glue 2/3: qualidade de dados (Silver).

Processa um dia ou um intervalo de dias, EM ORDEM: a duplicidade histórica do dia D compara
com os aprovados até D-1, então cada dia depende do anterior. Num intervalo, os dias rodam
na mesma sessão Spark (sem subir um job por dia).

Idempotente: rodar de novo sobrescreve as partições dos dias em silver, quarentena e métricas.

Uso:
  --dt_processamento     AAAA-MM-DD, primeiro dia (obrigatório)
  --dt_fim               AAAA-MM-DD, último dia (opcional; reprocessamento em cascata)
  --lookback_dias        janela de unicidade histórica (padrão config)
  --limite_rejeicao_pct  circuit breaker (padrão config)
"""
import sys
from datetime import timedelta

from pyspark import StorageLevel
from pyspark.sql import functions as F

from saldo_contrato import config
from saldo_contrato.io import gravar_particoes, ler_particao, tabela_existe
from saldo_contrato.logs import JobLogger
from saldo_contrato.periodo import intervalo
from saldo_contrato.runtime import criar_spark, ler_argumentos
from saldo_contrato.transforms.silver import classificar, metricas, separar


class LoteRejeitado(Exception):
    """Falha de negócio (circuit breaker). Não adianta re-tentar: o dado precisa ser corrigido."""


def ids_aprovados_anteriores(spark, dia, lookback):
    if not tabela_existe(spark, config.TB_SILVER):
        return spark.createDataFrame([], "id_transacao string")
    return spark.table(config.TB_SILVER).where(
        F.col("dt_processamento").between(F.lit(dia - timedelta(days=lookback)), F.lit(dia - timedelta(days=1)))
    ).select("id_transacao")


def processar_dia(spark, dia, lookback, limite, run_id, log):
    dt = dia.isoformat()
    bronze_dia = ler_particao(spark, config.TB_BRONZE, "dt_processamento", dt)
    cosif = spark.table(config.TB_COSIF)

    # Cache: o resultado classificado é consumido 3 vezes (métricas, válidos, quarentena).
    # MEMORY_AND_DISK: o excedente vai para disco local em vez de ser recomputado.
    classificado = classificar(bronze_dia, cosif, ids_aprovados_anteriores(spark, dia, lookback)) \
        .persist(StorageLevel.MEMORY_AND_DISK)
    try:
        total = classificado.count()
        if total == 0:
            raise LoteRejeitado(f"Nenhum registro na Bronze para {dt}. Verificar a ingestão.")

        met = metricas(classificado, dt, run_id)
        validos, quarentena = separar(classificado, run_id)

        # Quarentena e métricas são gravadas ANTES do circuit breaker: se o lote for barrado,
        # o time precisa justamente desses dados para investigar.
        gravar_particoes(spark, quarentena, config.TB_QUARENTENA, "dt_processamento",
                         comentario="Registros reprovados nas regras de DQ, com motivos")
        gravar_particoes(spark, met, config.TB_DQ_METRICAS, "dt_processamento",
                         comentario="Métricas de qualidade por regra e por lote")

        resumo = {r["regra"]: r["qtd_registros"] for r in met.collect()}
        qtd_rej = resumo.get("TOTAL_QUARENTENA", 0)
        pct_rej = round(qtd_rej * 100.0 / total, 4)
        log.info("dq_resumo", dt_processamento=dt, total=total, pct_rejeitado=pct_rej, metricas=resumo)

        if pct_rej > limite:
            raise LoteRejeitado(f"Rejeição de {pct_rej}% acima do limite de {limite}% para {dt}")

        gravar_particoes(spark, validos, config.TB_SILVER, "dt_processamento",
                         comentario="Silver: transações aprovadas nas regras de DQ, enriquecidas com COSIF")
        log.info("dia_concluido", dt_processamento=dt,
                 qtd_validos=resumo.get("TOTAL_VALIDOS", 0), qtd_quarentena=qtd_rej)
    finally:
        classificado.unpersist()


def main():
    args = ler_argumentos(
        ["dt_processamento"],
        {"dt_fim": None,
         "lookback_dias": str(config.LOOKBACK_UNICIDADE_DIAS),
         "limite_rejeicao_pct": str(config.LIMITE_REJEICAO_PCT)},
    )
    dias = intervalo(args["dt_processamento"], args["dt_fim"])
    lookback = int(args["lookback_dias"])
    limite = float(args["limite_rejeicao_pct"])

    log = JobLogger("silver_qualidade", run_id=args["run_id"],
                    dt_inicio=dias[0].isoformat(), dt_fim=dias[-1].isoformat())
    spark = criar_spark("silver_qualidade", args["ambiente"], args["warehouse"])
    try:
        for dia in dias:
            processar_dia(spark, dia, lookback, limite, args["run_id"], log)

        # Saldo e duplicidade dependem do histórico: se existem dias depois do intervalo,
        # eles também precisam ser reprocessados para refletir esta correção.
        if tabela_existe(spark, config.TB_SILVER):
            posteriores = [str(r[0]) for r in spark.table(config.TB_SILVER)
                           .where(F.col("dt_processamento") > F.lit(dias[-1]))
                           .select("dt_processamento").distinct().orderBy("dt_processamento").collect()]
            if posteriores:
                log.warning("reprocessamento_em_cascata", "Dias posteriores podem mudar; reprocessar até o último",
                            datas_posteriores=posteriores)
        log.info("fim", dias=len(dias))
    except Exception:
        log.error("falha", "Job Silver falhou")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
