"""Executa os jobs reais (main de cada um) trocando só a camada de armazenamento.

O que é exercitado de verdade: argumentos, laço por dia, circuit breaker, checagens de
integridade, ordem das escritas, avisos de cascata, idempotência por partição.
O que é simulado: as tabelas Iceberg viram pastas Parquet com sobrescrita dinâmica de partição
(mesma semântica de overwritePartitions). O caminho Iceberg real roda no Docker (`app tudo`).
"""
import importlib
import os
import shutil
import sys
import uuid

from pyspark.sql import SparkSession

RAIZ = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(RAIZ, "src"))
sys.path.insert(0, os.path.join(RAIZ, "jobs"))

from saldo_contrato import io as sio  # noqa: E402
from saldo_contrato import runtime  # noqa: E402


class Armazenamento:
    def __init__(self, base):
        self.base = base

    def caminho(self, tabela):
        return os.path.join(self.base, tabela.replace(".", "__"))

    def instalar(self):
        arm = self

        def table(spark, nome):
            p = arm.caminho(nome)
            if not os.path.isdir(p) or not any(f.endswith(".parquet") or "=" in f for f in os.listdir(p)):
                raise Exception(f"TABLE_OR_VIEW_NOT_FOUND {nome}")
            return spark.read.parquet(p)

        def gravar_particoes(spark, df, tabela, coluna, ordenar_por=None, comentario=None):
            # Materializa antes: o df pode ter sido lido da própria tabela (Gold lê o snapshot de D-1).
            tmp = arm.caminho(tabela) + "__tmp_" + uuid.uuid4().hex[:6]
            df.write.mode("overwrite").parquet(tmp)
            novo = spark.read.parquet(tmp)
            (novo.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
             .partitionBy(coluna).parquet(arm.caminho(tabela)))
            shutil.rmtree(tmp, ignore_errors=True)

        def gravar_completa(spark, df, tabela, comentario=None):
            df.write.mode("overwrite").parquet(arm.caminho(tabela))

        def gravar_append(spark, df, tabela, coluna, comentario=None):
            df.write.mode("append").partitionBy(coluna).parquet(arm.caminho(tabela))

        originais = (SparkSession.table, sio.gravar_particoes, sio.gravar_completa, sio.gravar_append)
        SparkSession.table = table
        sio.gravar_particoes = gravar_particoes
        sio.gravar_completa = gravar_completa
        sio.gravar_append = gravar_append

        def desfazer():
            SparkSession.table, sio.gravar_particoes, sio.gravar_completa, sio.gravar_append = originais
        return desfazer


def criar_spark_teste(app_name, ambiente="local", warehouse=None):
    s = (SparkSession.builder.master("local[2]").appName(app_name)
         .config("spark.sql.session.timeZone", "America/Sao_Paulo")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


def rodar_job(modulo, *args):
    """Importa o job, troca criar_spark e as funções de IO que ele importou, e roda o main()."""
    job = importlib.import_module(modulo)
    job.criar_spark = criar_spark_teste
    for nome in ("gravar_particoes", "gravar_completa", "gravar_append"):
        if hasattr(job, nome):
            setattr(job, nome, getattr(sio, nome))
    sys.argv = [modulo, "--ambiente", "local", *args]
    job.main()
