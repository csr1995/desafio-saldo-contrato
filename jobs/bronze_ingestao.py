"""Job Glue 1/3: ingestão Bronze.

Lê o(s) CSV(s) de origem, tipa conforme o contrato e grava em Iceberg V3
particionado por dt_processamento. Também (re)carrega o domínio COSIF.

Uso:
  --source_path  caminho do CSV de transações (arquivo ou pasta)
  --cosif_path   caminho do CSV de domínio COSIF
  --formato_origem  csv (dataset do desafio) | parquet (origem prevista no contrato de dados)
  --ambiente     local | aws        --warehouse  s3://... (aws)
"""
import sys

from pyspark.sql import functions as F

from saldo_contrato import config
from saldo_contrato.io import gravar_completa, gravar_particoes
from saldo_contrato.logs import JobLogger
from saldo_contrato.runtime import criar_spark, ler_argumentos
from saldo_contrato.transforms.bronze import (
    SCHEMA_COSIF_ORIGEM, SCHEMA_ORIGEM_CSV, FormatoOrigemInvalido, ler_csv, ler_parquet_contrato,
    tipar_cosif, tipar_transacoes,
)


def main():
    args = ler_argumentos(["source_path", "cosif_path"], {"formato_origem": "csv"})
    log = JobLogger("bronze_ingestao", run_id=args["run_id"])
    spark = criar_spark("bronze_ingestao", args["ambiente"], args["warehouse"])
    try:
        log.info("inicio", source_path=args["source_path"])

        cosif = tipar_cosif(ler_csv(spark, args["cosif_path"], SCHEMA_COSIF_ORIGEM))
        gravar_completa(spark, cosif, config.TB_COSIF, "Domínio COSIF (referencial)")
        log.info("cosif_carregado", qtd=cosif.count())

        formato = args["formato_origem"]
        if formato == "parquet":
            origem = ler_parquet_contrato(spark, args["source_path"], log)
        elif formato == "csv":
            origem = ler_csv(spark, args["source_path"], SCHEMA_ORIGEM_CSV)
        else:
            raise FormatoOrigemInvalido(f"formato_origem não suportado: {formato}")
        bronze = tipar_transacoes(origem, args["run_id"]).cache()
        try:
            # Primeira ação: é aqui que o Spark confere o cabeçalho do CSV. Precisa ser sobre o df em
            # cache (todas as colunas): um count() direto no leitor poda as colunas e não confere nada.
            bronze.count()
        except Exception as e:
            if "header" in str(e).lower() or "does not conform" in str(e):
                raise FormatoOrigemInvalido(f"Cabeçalho do arquivo fora do contrato: {e}") from e
            raise

        por_dia = {str(r["dt_processamento"]): r["qtd"] for r in
                   bronze.groupBy("dt_processamento").agg(F.count(F.lit(1)).alias("qtd")).collect()}
        sem_data = por_dia.pop("None", 0)
        if sem_data:
            # Sem dt_processamento não há partição de destino nem dia contábil. Fica na partição
            # NULL da Bronze (não se perde) e gera alerta. Ver melhorias no docs/04.
            log.warning("registros_sem_dt_processamento", qtd=sem_data)

        gravar_particoes(spark, bronze, config.TB_BRONZE, "dt_processamento",
                         comentario="Bronze: transações contábeis tipadas conforme contrato, sem filtro")
        corrompidas = bronze.where(F.col("_registro_corrompido").isNotNull()).count()
        if corrompidas:
            log.warning("linhas_malformadas", "Linhas com layout inválido; vão para quarentena na Silver",
                        qtd=corrompidas)
        log.info("fim", particoes=por_dia, total=sum(por_dia.values()) + sem_data)
    except Exception:
        log.error("falha", "Job Bronze falhou")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
