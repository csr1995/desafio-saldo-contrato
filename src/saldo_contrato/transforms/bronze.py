"""Bronze: o dado como chegou, tipado conforme o contrato, sem descartar nada.

Formatos de ingestão (ver docs/05):
- CSV: schema explícito, sem inferSchema; enforceSchema=false faz o Spark conferir o cabeçalho
  com o contrato (coluna trocada de ordem ou renomeada = falha, em vez de dado na coluna errada);
  linha com número de campos diferente vai inteira para _registro_corrompido (vira quarentena).
- Parquet: o tipo do arquivo não é a referência, o contrato é. Coluna obrigatória ausente = falha;
  coluna a mais = alerta de schema drift (ignorada); tudo passa pela mesma tipagem do CSV.

Decisões:
- O CSV é lido 100% como STRING com schema explícito (sem inferSchema). Inferência
  lê o arquivo duas vezes e pode "adivinhar" tipos errados; o contrato já diz os tipos.
- A tipagem usa try_cast: valor que não converte vira NULL e o nome do campo é
  registrado em _erros_conversao. Nada é descartado aqui; quem decide é a Silver.
- Colunas técnicas (_arquivo_origem, _dt_ingestao, _run_id) dão rastreabilidade:
  qualquer linha da Gold pode ser rastreada até o arquivo e a execução de origem.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

TIPOS_CONTRATO_DADOS = {
    "id_transacao": "string",
    "id_contrato": "string",
    "id_conta": "string",
    "cod_agencia": "string",
    "tipo_contrato": "string",
    "tipo_lancamento": "string",
    "valor_lancamento": "decimal(18,2)",
    "dt_lancamento": "timestamp",
    "dt_processamento": "date",
    "cod_cosif": "string",
    "flag_estorno": "boolean",
    "id_lote": "string",
}

COLUNA_CORROMPIDA = "_registro_corrompido"
SCHEMA_ORIGEM = StructType([StructField(c, StringType(), True) for c in TIPOS_CONTRATO_DADOS])
SCHEMA_ORIGEM_CSV = StructType(SCHEMA_ORIGEM.fields + [StructField(COLUNA_CORROMPIDA, StringType(), True)])


class FormatoOrigemInvalido(Exception):
    """Arquivo fora do contrato (layout, cabeçalho, colunas). Não adianta re-tentar."""

SCHEMA_COSIF_ORIGEM = StructType(
    [StructField(c, StringType(), True) for c in ["cod_cosif", "descricao", "natureza", "tipo_contrato_associado"]]
)


def ler_csv(spark, caminho, schema):
    leitor = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")          # não derruba o lote por uma linha ruim...
        .option("encoding", "UTF-8")
        .option("enforceSchema", "false")      # ...mas cabeçalho fora do contrato derruba
        .schema(schema)
    )
    if COLUNA_CORROMPIDA in schema.fieldNames():
        leitor = leitor.option("columnNameOfCorruptRecord", COLUNA_CORROMPIDA)
    return leitor.csv(caminho)


def ler_parquet_contrato(spark, caminho, log=None):
    """Lê Parquet e o alinha ao contrato: todas as colunas como string, mesma tipagem do CSV."""
    df = spark.read.parquet(caminho)
    presentes = set(df.columns)
    faltando = [c for c in TIPOS_CONTRATO_DADOS if c not in presentes]
    if faltando:
        raise FormatoOrigemInvalido(f"Colunas do contrato ausentes no Parquet: {faltando}")
    extras = sorted(presentes - set(TIPOS_CONTRATO_DADOS))
    if extras and log:
        log.warning("schema_drift", "Colunas fora do contrato ignoradas", colunas=extras)
    return df.select(*[F.col(c).cast("string").alias(c) for c in TIPOS_CONTRATO_DADOS],
                     F.lit(None).cast("string").alias(COLUNA_CORROMPIDA))


def _limpo(coluna):
    """Trim e string vazia -> NULL (vazio e nulo são a mesma violação de completude)."""
    return F.when(F.trim(F.col(coluna)) == "", None).otherwise(F.trim(F.col(coluna)))


def tipar_transacoes(df_raw, run_id):
    colunas, erros = [], []
    for campo, tipo in TIPOS_CONTRATO_DADOS.items():
        bruto = _limpo(campo)
        if tipo == "boolean":
            # Aceita só "true"/"false" (case-insensitive). Evita que "1", "S" etc. passem calados.
            convertido = (
                F.when(F.lower(bruto) == "true", F.lit(True))
                .when(F.lower(bruto) == "false", F.lit(False))
                .otherwise(F.lit(None).cast("boolean"))
            )
        elif tipo == "string":
            convertido = bruto
        else:
            convertido = F.expr(f"try_cast(trim({campo}) as {tipo})")
            convertido = F.when(bruto.isNull(), None).otherwise(convertido)
        colunas.append(convertido.alias(campo))
        erros.append(F.when(bruto.isNotNull() & convertido.isNull(), F.lit(campo)))

    # Hash SHA-256 do conteúdo de negócio: distingue reenvio idêntico (cópia exata) de dois
    # lançamentos diferentes com o mesmo id_transacao. Nulo vira um marcador para não colidir com "".
    hash_registro = F.sha2(F.concat_ws("|", *[F.coalesce(_limpo(c), F.lit("<nulo>")) for c in TIPOS_CONTRATO_DADOS]), 256)
    corrompido = F.col(COLUNA_CORROMPIDA) if COLUNA_CORROMPIDA in df_raw.columns else F.lit(None).cast("string")

    return df_raw.select(
        *colunas,
        F.filter(F.array(*erros), lambda x: x.isNotNull()).alias("_erros_conversao"),
        corrompido.alias(COLUNA_CORROMPIDA),
        hash_registro.alias("_hash_registro"),
        F.input_file_name().alias("_arquivo_origem"),
        F.current_timestamp().alias("_dt_ingestao"),
        F.lit(run_id).alias("_run_id"),
    )


def tipar_cosif(df_raw):
    return df_raw.select(
        *[_limpo(c).alias(c) for c in df_raw.columns]
    ).where(F.col("cod_cosif").isNotNull())
