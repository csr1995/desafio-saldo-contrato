"""Silver: aplica as regras de qualidade, separa válidos de quarentena e gera métricas.

Princípios (detalhados em docs/02_RELATORIO_QUALIDADE_DADOS.md):
1. Não corrigir dado regulatório por inferência. O pipeline não "adivinha" valor,
   conta ou código contábil. O que viola regra vai para quarentena com o motivo.
2. Não descartar. Quarentena é uma tabela consultável, com todos os campos originais,
   todos os motivos (uma linha pode violar várias regras) e rastreabilidade.
3. Conservação: qtd_bronze = qtd_silver + qtd_quarentena, sempre. É a prova de que
   nenhuma linha "sumiu" no caminho (usada na reconciliação da Gold).

Regras bloqueantes (vão para quarentena):
  R01_COMPLETUDE           campo obrigatório nulo ou vazio
  R02_TIPO_INVALIDO        valor presente mas não converte para o tipo do contrato
  R03_DUPLICIDADE_LOTE     id_transacao repetido dentro do mesmo dt_processamento
  R04_DUPLICIDADE_HIST     id_transacao já APROVADO (Silver) em dt_processamento anterior
  R05_VALOR_NAO_POSITIVO   valor_lancamento <= 0
  R06_DATA_INCOERENTE      data de dt_lancamento > dt_processamento
  R07_COSIF_INEXISTENTE    cod_cosif fora da tabela de domínio
  R08_DOMINIO_INVALIDO     tipo_contrato ou tipo_lancamento fora da lista do contrato
  R09_LINHA_MALFORMADA     linha do arquivo com número de campos diferente do contrato
  R10_COPIA_EXATA          cópia idêntica (mesmo hash SHA-256) de um registro do mesmo lote;
                           a primeira ocorrência segue, as cópias vão para quarentena

Duplicidade no lote, em dois casos:
  - mesmo id_transacao com conteúdos DIFERENTES (hashes distintos) -> R03 em TODAS as
    ocorrências: não há como saber qual é a verdadeira;
  - mesmo id_transacao com conteúdo IDÊNTICO (um só hash) -> reenvio técnico: uma ocorrência
    segue, as demais são R10. Neste dataset não há cópias exatas (0 casos), mas a regra existe
    porque reenvio idêntico é o caso mais comum em produção.

Alertas (não bloqueiam, ficam registrados na linha e nas métricas):
  A01_COSIF_X_TIPO_CONTRATO  cod_cosif existe, mas é de outro tipo de contrato
  A02_CONTA_X_CONTRATO       id_conta diferente do prefixo de id_contrato
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from saldo_contrato.config import CAMPOS_OBRIGATORIOS, TIPOS_CONTRATO, TIPOS_LANCAMENTO

REGRAS_BLOQUEANTES = [
    "R01_COMPLETUDE", "R02_TIPO_INVALIDO", "R03_DUPLICIDADE_LOTE", "R04_DUPLICIDADE_HIST",
    "R05_VALOR_NAO_POSITIVO", "R06_DATA_INCOERENTE", "R07_COSIF_INEXISTENTE", "R08_DOMINIO_INVALIDO",
    "R09_LINHA_MALFORMADA", "R10_COPIA_EXATA",
]
ALERTAS = ["A01_COSIF_X_TIPO_CONTRATO", "A02_CONTA_X_CONTRATO"]


def _sem_nulos(*itens):
    return F.filter(F.array(*itens), lambda x: x.isNotNull())


def classificar(bronze_dia, cosif, ids_historicos):
    """Marca cada linha com os motivos de rejeição e os alertas.

    bronze_dia      registros de UM dt_processamento (Bronze tipada)
    cosif           tabela de domínio (8 linhas -> broadcast)
    ids_historicos  id_transacao APROVADOS (Silver) em dt_processamento anteriores, na janela de lookback

    Por que comparar com os aprovados, e não com tudo que já chegou na Bronze: um registro que
    foi para a quarentena não entrou no saldo. Se o produtor corrige e reenvia o mesmo
    id_transacao num lote posterior, a correção precisa ser aceita. Comparar com a Bronze a
    barraria como duplicada e o lançamento nunca entraria no saldo.
    """
    # Contagem por id_transacao dentro do lote. Window em vez de groupBy+join:
    # mesmo custo de shuffle, uma leitura a menos.
    janela_id = Window.partitionBy("id_transacao")
    ordem_copia = Window.partitionBy("id_transacao").orderBy("_arquivo_origem", "_hash_registro")
    sem_id = F.col("id_transacao").isNull()
    df = (
        bronze_dia
        .withColumn("_qtd_mesmo_id", F.when(sem_id, F.lit(1)).otherwise(F.count(F.lit(1)).over(janela_id)))
        # size(collect_set) = nº de conteúdos distintos para o mesmo id (countDistinct não roda em window)
        .withColumn("_qtd_versoes", F.when(sem_id, F.lit(1))
                    .otherwise(F.size(F.collect_set("_hash_registro").over(janela_id))))
        .withColumn("_ordem_copia", F.when(sem_id, F.lit(1)).otherwise(F.row_number().over(ordem_copia)))
    )

    historico = ids_historicos.select("id_transacao").distinct().withColumn("_id_ja_aprovado", F.lit(True))
    df = df.join(historico, on="id_transacao", how="left")

    # Broadcast: domínio minúsculo, evita shuffle da tabela grande.
    dominio = cosif.select(
        "cod_cosif",
        F.col("descricao").alias("cosif_descricao"),
        F.col("natureza").alias("cosif_natureza"),
        F.col("tipo_contrato_associado").alias("cosif_tipo_contrato"),
        F.lit(True).alias("_cosif_existe"),
    )
    df = df.join(F.broadcast(dominio), on="cod_cosif", how="left")

    campos_nulos = _sem_nulos(*[
        F.when(F.col(c).isNull() & ~F.array_contains(F.col("_erros_conversao"), c), F.lit(c))
        for c in CAMPOS_OBRIGATORIOS
    ])

    motivos = _sem_nulos(
        F.when(F.size(campos_nulos) > 0, F.lit("R01_COMPLETUDE")),
        F.when(F.size("_erros_conversao") > 0, F.lit("R02_TIPO_INVALIDO")),
        F.when((F.col("_qtd_mesmo_id") > 1) & (F.col("_qtd_versoes") > 1), F.lit("R03_DUPLICIDADE_LOTE")),
        F.when(F.col("_id_ja_aprovado"), F.lit("R04_DUPLICIDADE_HIST")),
        F.when(F.col("valor_lancamento") <= 0, F.lit("R05_VALOR_NAO_POSITIVO")),
        # Atenção: compara DATA com DATA. Comparar o TIMESTAMP direto com a DATE converteria
        # dt_processamento para 00:00:00 e rejeitaria quase todo lançamento feito no próprio dia.
        F.when(F.to_date("dt_lancamento") > F.col("dt_processamento"), F.lit("R06_DATA_INCOERENTE")),
        F.when(F.col("cod_cosif").isNotNull() & F.col("_cosif_existe").isNull(), F.lit("R07_COSIF_INEXISTENTE")),
        F.when(
            (F.col("tipo_contrato").isNotNull() & ~F.col("tipo_contrato").isin(TIPOS_CONTRATO))
            | (F.col("tipo_lancamento").isNotNull() & ~F.col("tipo_lancamento").isin(TIPOS_LANCAMENTO)),
            F.lit("R08_DOMINIO_INVALIDO"),
        ),
        F.when(F.col("_registro_corrompido").isNotNull(), F.lit("R09_LINHA_MALFORMADA")),
        F.when((F.col("_qtd_versoes") == 1) & (F.col("_ordem_copia") > 1), F.lit("R10_COPIA_EXATA")),
    )

    alertas = _sem_nulos(
        F.when(
            F.col("_cosif_existe") & (F.col("cosif_tipo_contrato") != F.col("tipo_contrato")),
            F.lit("A01_COSIF_X_TIPO_CONTRATO"),
        ),
        F.when(
            F.col("id_conta").isNotNull() & F.col("id_contrato").isNotNull()
            & (F.split("id_contrato", "-").getItem(0) != F.col("id_conta")),
            F.lit("A02_CONTA_X_CONTRATO"),
        ),
    )

    return (
        df.withColumn("dq_campos_nulos", campos_nulos)
        .withColumn("dq_motivos", motivos)
        .withColumn("dq_alertas", alertas)
        .drop("_qtd_mesmo_id", "_qtd_versoes", "_ordem_copia", "_id_ja_aprovado", "_cosif_existe")
    )


COLUNAS_SILVER = [
    "id_transacao", "id_contrato", "id_conta", "cod_agencia", "tipo_contrato", "tipo_lancamento",
    "valor_lancamento", "dt_lancamento", "dt_processamento", "cod_cosif", "flag_estorno", "id_lote",
    "cosif_descricao", "cosif_natureza", "cosif_tipo_contrato", "dq_alertas",
    "_arquivo_origem", "_dt_ingestao", "_hash_registro",
]


def separar(classificado, run_id):
    validos = (
        classificado.where(F.size("dq_motivos") == 0)
        .select(*COLUNAS_SILVER)
        .withColumn("_run_id", F.lit(run_id))
    )
    quarentena = (
        classificado.where(F.size("dq_motivos") > 0)
        .select(*COLUNAS_SILVER, "dq_motivos", "dq_campos_nulos", "_erros_conversao",
                "_registro_corrompido")
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("status_tratativa", F.lit("PENDENTE"))
    )
    return validos, quarentena


def metricas(classificado, dt_processamento, run_id):
    """Uma linha por regra/alerta + totais. Alimenta o dashboard de DQ e o circuit breaker."""
    total = classificado.count()
    valor = F.coalesce(F.sum("valor_lancamento"), F.lit(0)).cast("decimal(20,2)")

    por_regra = (
        classificado.select(F.explode("dq_motivos").alias("regra"), "valor_lancamento")
        .unionByName(classificado.select(F.explode("dq_alertas").alias("regra"), "valor_lancamento"))
        .groupBy("regra")
        .agg(F.count(F.lit(1)).alias("qtd_registros"), valor.alias("valor_afetado"))
    )
    totais = classificado.select(
        F.when(F.size("dq_motivos") > 0, "TOTAL_QUARENTENA").otherwise("TOTAL_VALIDOS").alias("regra"),
        "valor_lancamento",
    ).groupBy("regra").agg(F.count(F.lit(1)).alias("qtd_registros"), valor.alias("valor_afetado"))

    return (
        por_regra.unionByName(totais)
        .withColumn("tipo", F.when(F.col("regra").startswith("A"), "ALERTA")
                    .when(F.col("regra").startswith("R"), "BLOQUEANTE").otherwise("TOTAL"))
        .withColumn("qtd_total_lote", F.lit(total))
        .withColumn("pct_lote", F.round(F.col("qtd_registros") * 100.0 / F.lit(max(total, 1)), 4))
        .withColumn("dt_processamento", F.lit(dt_processamento).cast("date"))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_dt_execucao", F.current_timestamp())
    )
