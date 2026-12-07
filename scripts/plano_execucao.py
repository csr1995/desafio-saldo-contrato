"""Mostra o plano físico do Spark para a Silver e a Gold, e aponta as otimizações nele.

Uso (no container):  docker compose run --rm app plano
Não precisa de Iceberg: lê os CSVs e aplica as mesmas transformações dos jobs.

O que procurar no plano (é o que se mostra na defesa):
- BroadcastHashJoin no join com o COSIF: a tabela grande não é embaralhada.
- Exchange hashpartitioning(id_transacao): o único shuffle da Silver (window de duplicidade).
- HashAggregate parcial ANTES do Exchange na Gold: agregação map-side (combine), que reduz o
  volume embaralhado e neutraliza o skew de contas com muitos lançamentos.
- AdaptiveSparkPlan: AQE ligado (coalesce de partições e skew join). O plano impresso é o
  inicial (isFinalPlan=false); o final, já reotimizado em tempo de execução, aparece no Spark UI.
"""
import os
import re
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from saldo_contrato.transforms import bronze as B  # noqa: E402
from saldo_contrato.transforms import gold as G  # noqa: E402
from saldo_contrato.transforms import silver as S  # noqa: E402

DADOS = os.environ.get("DADOS", "dados")

spark = (SparkSession.builder.master("local[*]").appName("plano")
         .config("spark.sql.session.timeZone", "America/Sao_Paulo")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.adaptive.skewJoin.enabled", "true")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

cosif = B.tipar_cosif(B.ler_csv(spark, f"{DADOS}/cosif_dominio.csv", B.SCHEMA_COSIF_ORIGEM))
bronze = B.tipar_transacoes(B.ler_csv(spark, f"{DADOS}/fin_contabilidade_saldo_contrato.csv", B.SCHEMA_ORIGEM_CSV), "plano")
dia = bronze.where(F.col("dt_processamento") == F.lit(date(2026, 8, 20)))
classificado = S.classificar(dia, cosif, spark.createDataFrame([], "id_transacao string"))
validos, _ = S.separar(classificado, "plano")
# Nos jobs a Gold lê a Silver já gravada; aqui gravamos num diretório temporário para o plano da
# Gold mostrar só o trabalho da Gold (e não a linhagem inteira da Silver).
TMP = "/tmp/plano_silver"
validos.write.mode("overwrite").parquet(TMP)
validos = spark.read.parquet(TMP)
vazio = spark.createDataFrame([], "id_contrato string, id_conta string, cod_agencia string, "
                                  "tipo_contrato string, saldo_final decimal(20,2)")
saldo = G.saldo_contrato(validos, vazio, [date(2026, 8, 20)], "plano")

MARCADORES = {
    "BroadcastHashJoin": "lado pequeno em broadcast (Silver: COSIF; Gold: calendário)",
    "Exchange hashpartitioning(id_transacao": "shuffle por id_transacao (window de duplicidade)",
    "Exchange hashpartitioning(id_contrato": "shuffle por id_contrato (saldo por contrato)",
    "partial_": "agregação parcial antes do shuffle (map-side combine)",
    "Window": "window (duplicidade na Silver; soma acumulada na Gold)",
    "AdaptiveSparkPlan": "AQE ligado",
}


def mostrar(titulo, df):
    plano = df._jdf.queryExecution().executedPlan().toString()
    print(f"\n{'=' * 90}\n{titulo}\n{'=' * 90}")
    for linha in plano.splitlines():          # linhas cortadas: legível na projeção
        print(linha if len(linha) <= 150 else linha[:147] + "...")
    print("--- otimizações encontradas no plano ---")
    for marca, explicacao in MARCADORES.items():
        n = len(re.findall(re.escape(marca), plano))
        if n:
            print(f"  [{n}x] {marca:45s} {explicacao}")
    shuffles = len(re.findall(r"Exchange (hash|range|single|round)", plano))
    print(f"  Shuffles (Exchange) no total: {shuffles}")


mostrar("SILVER: classificação de qualidade (um dia)", classificado)
mostrar("GOLD: saldo por contrato (um dia)", saldo)
spark.stop()
