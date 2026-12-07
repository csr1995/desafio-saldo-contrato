"""Infra de execução: argumentos do job e SparkSession.

Mesmo código roda local (Docker) e no AWS Glue 5.1. A diferença fica isolada aqui:
- local: catálogo Iceberg do tipo "hadoop" em disco (simula o Glue Data Catalog);
- aws:   catálogo Iceberg do tipo GlueCatalog, dados no S3 via S3FileIO.
"""
import os
import sys
import uuid

from pyspark.sql import SparkSession

from saldo_contrato.config import CATALOGO

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0"  # mesma versão do Glue 5.1


def ler_argumentos(obrigatorios, opcionais=None):
    """Lê argumentos no formato do Glue (--chave valor).

    No Glue o padrão é awsglue.utils.getResolvedOptions, mas ele não existe fora do
    runtime do Glue. Este parser aceita o mesmo formato e ignora argumentos que o
    próprio Glue injeta (--JOB_NAME, --TempDir etc.), então serve nos dois ambientes.
    """
    opcionais = dict(opcionais or {})
    brutos, i, argv = {}, 0, sys.argv[1:]
    while i < len(argv):
        token = argv[i]
        if token.startswith("--"):
            chave = token[2:]
            if "=" in chave:
                chave, valor = chave.split("=", 1)
                i += 1
            elif i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                valor = argv[i + 1]
                i += 2
            else:
                valor = "true"
                i += 1
            brutos[chave] = valor
        else:
            i += 1

    faltando = [c for c in obrigatorios if c not in brutos]
    if faltando:
        raise ValueError(f"Argumentos obrigatórios ausentes: {faltando}")

    resultado = {**opcionais, **{k: v for k, v in brutos.items() if k in set(obrigatorios) | set(opcionais)}}
    resultado.setdefault("ambiente", "local")
    resultado["ambiente"] = brutos.get("ambiente", resultado["ambiente"])
    resultado["warehouse"] = brutos.get("warehouse", resultado.get("warehouse"))
    resultado["run_id"] = brutos.get("JOB_RUN_ID") or brutos.get("run_id") or uuid.uuid4().hex[:12]
    return resultado


def criar_spark(app_name, ambiente="local", warehouse=None):
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        # AQE: ajusta nº de partições de shuffle em tempo de execução e trata skew em joins.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        # Datas/horas do contrato são BRT. Fixar o timezone evita que to_date(dt_lancamento)
        # mude de dia dependendo de onde o job roda.
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .config(f"spark.sql.catalog.{CATALOGO}", "org.apache.iceberg.spark.SparkCatalog")
    )

    if ambiente == "aws":
        if not warehouse:
            raise ValueError("Informe --warehouse s3://bucket/prefixo no ambiente aws")
        builder = (
            builder.config(f"spark.sql.catalog.{CATALOGO}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
            .config(f"spark.sql.catalog.{CATALOGO}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
            .config(f"spark.sql.catalog.{CATALOGO}.warehouse", warehouse)
        )
    else:
        builder = builder.master("local[*]")
        # Na imagem Docker o jar do Iceberg já vem embutido (ICEBERG_JAR_EMBUTIDO=1), então a
        # execução não depende de internet. Fora do Docker, baixa do Maven na primeira vez.
        if os.environ.get("ICEBERG_JAR_EMBUTIDO") != "1":
            builder = builder.config("spark.jars.packages", ICEBERG_PACKAGE)
        builder = (
            builder.config(f"spark.sql.catalog.{CATALOGO}.type", "hadoop")
            .config(f"spark.sql.catalog.{CATALOGO}.warehouse", warehouse or "/workspace/warehouse")
            .config("spark.sql.shuffle.partitions", "8")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
