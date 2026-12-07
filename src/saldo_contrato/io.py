"""Leitura e escrita em tabelas Iceberg.

Regra de ouro da escrita: toda tabela diária é gravada com overwritePartitions()
(INSERT OVERWRITE dinâmico). Rodar o mesmo dia duas vezes substitui a partição
daquele dia de forma atômica (um único commit/snapshot Iceberg) e não duplica dado.
"""
from pyspark.sql import functions as F

from saldo_contrato.config import ICEBERG_TBLPROPERTIES


def _namespace(tabela):
    return tabela.rsplit(".", 1)[0]


def tabela_existe(spark, tabela):
    try:
        spark.table(tabela).schema  # noqa: B018  (só força a resolução no catálogo)
        return True
    except Exception:  # AnalysisException: tabela/namespace inexistente
        return False


def _aplicar_propriedades(writer, comentario=None):
    for k, v in ICEBERG_TBLPROPERTIES.items():
        writer = writer.tableProperty(k, v)
    if comentario:
        writer = writer.tableProperty("comment", comentario)
    return writer


def gravar_particoes(spark, df, tabela, coluna_particao, ordenar_por=None, comentario=None):
    """Cria a tabela (V3, particionada) se não existir; senão sobrescreve só as partições presentes no df."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {_namespace(tabela)}")
    if not tabela_existe(spark, tabela):
        writer = df.writeTo(tabela).using("iceberg").partitionedBy(F.col(coluna_particao))
        _aplicar_propriedades(writer, comentario).create()
        if ordenar_por:
            # Ordenação dentro de cada arquivo: melhora min/max stats e o pruning em leituras por chave.
            spark.sql(f"ALTER TABLE {tabela} WRITE LOCALLY ORDERED BY {', '.join(ordenar_por)}")
        return
    df.writeTo(tabela).overwritePartitions()


def gravar_completa(spark, df, tabela, comentario=None):
    """Tabelas pequenas de referência (ex.: domínio COSIF): substituição total e atômica."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {_namespace(tabela)}")
    writer = df.writeTo(tabela).using("iceberg")
    _aplicar_propriedades(writer, comentario).createOrReplace()


def ler_particao(spark, tabela, coluna, valor):
    return spark.table(tabela).where(F.col(coluna) == F.lit(valor).cast("date"))


def gravar_append(spark, df, tabela, coluna_particao, comentario=None):
    """Tabelas de histórico (ex.: manifesto de publicação): só acrescenta, nunca sobrescreve."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {_namespace(tabela)}")
    if not tabela_existe(spark, tabela):
        writer = df.writeTo(tabela).using("iceberg").partitionedBy(F.col(coluna_particao))
        _aplicar_propriedades(writer, comentario).create()
        return
    df.writeTo(tabela).append()


def snapshot_atual(spark, tabela):
    """Id do snapshot Iceberg mais recente da tabela (None fora do Iceberg, ex.: testes)."""
    try:
        linha = spark.sql(
            f"SELECT snapshot_id FROM {tabela}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()
        return linha[0] if linha else None
    except Exception:
        return None
