"""Job Glue 3/3: saldos e visões contábeis (Gold).

Processa um dia ou um intervalo numa única execução. O cálculo é o mesmo nos dois casos
(ver transforms/gold.py): no dia a dia o intervalo tem 1 dia; no reprocessamento em cascata
(corrigir D exige recalcular D+1 em diante) passa-se --dt_fim e tudo roda de uma vez.

Uso:
  --dt_processamento   AAAA-MM-DD, primeiro dia do período (obrigatório)
  --dt_fim             AAAA-MM-DD, último dia (opcional)
  --permitir_lacuna    true para aceitar ausência do snapshot de D-1 (só em carga inicial consciente)
"""
import sys
from datetime import timedelta

from pyspark.sql import functions as F

from saldo_contrato import config
from saldo_contrato.io import gravar_append, gravar_particoes, snapshot_atual, tabela_existe
from saldo_contrato.logs import JobLogger
from saldo_contrato.periodo import intervalo
from saldo_contrato.runtime import criar_spark, ler_argumentos
from saldo_contrato.transforms.gold import (
    checar_integridade, classificacao_cosif, manifesto_publicacao, reconciliacao_agencia, saldo_conta,
    saldo_contrato,
)

SCHEMA_SNAPSHOT_VAZIO = (
    "id_contrato string, id_conta string, cod_agencia string, tipo_contrato string, saldo_final decimal(20,2)"
)


class FalhaIntegridade(Exception):
    pass


def ler_periodo(spark, tabela, inicio, fim):
    return spark.table(tabela).where(F.col("dt_processamento").between(F.lit(inicio), F.lit(fim)))


def snapshot_abertura(spark, inicio, permitir_lacuna, log):
    """Saldo de D-1, onde D é o primeiro dia do período. Sem histórico (primeira carga): abertura zero."""
    vazio = spark.createDataFrame([], SCHEMA_SNAPSHOT_VAZIO)
    if not tabela_existe(spark, config.TB_GOLD_SALDO_CONTRATO):
        log.warning("sem_historico", "Primeira execução: saldo de abertura assumido como zero")
        return vazio

    tabela = spark.table(config.TB_GOLD_SALDO_CONTRATO)
    ultima = tabela.where(F.col("dt_referencia") < F.lit(inicio)).agg(F.max("dt_referencia")).first()[0]
    if ultima is None:
        log.warning("sem_historico_anterior", "Sem snapshot anterior ao período: saldo de abertura zero")
        return vazio
    if ultima != inicio - timedelta(days=1) and not permitir_lacuna:
        raise FalhaIntegridade(
            f"Último snapshot é {ultima}, esperado {inicio - timedelta(days=1)}. "
            "Reprocessar a partir do primeiro dia faltante (ou --permitir_lacuna true conscientemente)."
        )
    return tabela.where(F.col("dt_referencia") == F.lit(ultima))


def main():
    args = ler_argumentos(["dt_processamento"], {"dt_fim": None, "permitir_lacuna": "false"})
    datas = intervalo(args["dt_processamento"], args["dt_fim"])
    inicio, fim = datas[0], datas[-1]
    run_id = args["run_id"]

    log = JobLogger("gold_saldos", run_id=run_id, dt_inicio=inicio.isoformat(), dt_fim=fim.isoformat())
    spark = criar_spark("gold_saldos", args["ambiente"], args["warehouse"])
    try:
        silver = ler_periodo(spark, config.TB_SILVER, inicio, fim).cache()

        # Todo dia do período precisa ter Silver publicada. Dia sem Silver = Silver barrada ou não
        # executada; calcular saldo sem ele carregaria o saldo de ontem como se nada tivesse acontecido.
        dias_silver = {r[0] for r in silver.select("dt_processamento").distinct().collect()}
        faltando = [d.isoformat() for d in datas if d not in dias_silver]
        if faltando:
            raise FalhaIntegridade(f"Silver ausente para {faltando}. Processar a Silver antes da Gold.")

        abertura = snapshot_abertura(spark, inicio, args["permitir_lacuna"].lower() == "true", log).cache()
        snapshot = saldo_contrato(silver, abertura, datas, run_id).cache()

        # Todas as checagens rodam ANTES de qualquer escrita: ou o período sai inteiro, ou não sai.
        integridade = checar_integridade(silver, abertura, snapshot)
        for linha in integridade:
            log.info("integridade", **linha)
        falhas = [l for l in integridade
                  if any(l[k] != 0 for k in ("dif_movimento", "dif_saldo_anterior", "dif_equacao_saldo"))]
        if falhas or len(integridade) != len(datas):
            raise FalhaIntegridade(f"Checagem de saldo falhou: {falhas or 'datas sem snapshot'}")

        bronze = ler_periodo(spark, config.TB_BRONZE, inicio, fim)
        quarentena = ler_periodo(spark, config.TB_QUARENTENA, inicio, fim)
        recon = reconciliacao_agencia(silver, quarentena, bronze, run_id).cache()
        sem_conservacao = recon.where(~F.col("conservacao_ok")).count()
        if sem_conservacao:
            raise FalhaIntegridade(f"{sem_conservacao} agência/dia com Bronze != Silver + Quarentena")

        gravar_particoes(spark, snapshot, config.TB_GOLD_SALDO_CONTRATO, "dt_referencia",
                         ordenar_por=["id_contrato"], comentario="Saldo acumulado por contrato na data")
        gravar_particoes(spark, saldo_conta(snapshot), config.TB_GOLD_SALDO_CONTA, "dt_referencia",
                         ordenar_por=["id_conta"], comentario="Saldo consolidado por conta (soma dos contratos)")
        gravar_particoes(spark, classificacao_cosif(silver, run_id), config.TB_GOLD_COSIF, "dt_referencia",
                         comentario="Classificação contábil COSIF por tipo de contrato")
        gravar_particoes(spark, recon, config.TB_GOLD_RECONCILIACAO, "dt_referencia",
                         comentario="Débitos x créditos por agência e conservação de registros")

        # Último passo: o manifesto. Se o job cair antes daqui, nenhuma linha nova é publicada e o
        # consumidor continua lendo a versão anterior (consistente) das 4 tabelas.
        snapshots = {t: snapshot_atual(spark, t) for t in config.TABELAS_GOLD}
        gravar_append(spark, manifesto_publicacao(spark, datas, snapshots, run_id), config.TB_GOLD_PUBLICACAO,
                      "dt_referencia", comentario="Manifesto de publicação: snapshot de cada tabela Gold por data")
        log.info("publicado", snapshots={k.rsplit(".", 1)[1]: v for k, v in snapshots.items()})

        posteriores = [str(r[0]) for r in spark.table(config.TB_GOLD_SALDO_CONTRATO)
                       .where(F.col("dt_referencia") > F.lit(fim)).select("dt_referencia").distinct()
                       .orderBy("dt_referencia").collect()]
        if posteriores:
            # Saldo é acumulado: os dias seguintes ficaram desatualizados.
            log.warning("reprocessamento_em_cascata", "Reprocessar com --dt_fim até o último dia publicado",
                        datas_posteriores=posteriores)

        log.info("fim", dias=len(datas), qtd_linhas_snapshot=snapshot.count())
    except Exception:
        log.error("falha", "Job Gold falhou")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
