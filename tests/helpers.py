from saldo_contrato.transforms.bronze import SCHEMA_COSIF_ORIGEM, SCHEMA_ORIGEM, tipar_cosif, tipar_transacoes

COSIF = [
    ("1.1.1.00.0", "Disponibilidades - Conta Corrente", "ATIVO", "CC"),
    ("1.3.1.00.0", "Titulos - CDB", "ATIVO", "CDB"),
    ("4.1.1.00.0", "Rendas de Tarifas", "RECEITA", "CC"),
]

BASE = {
    "id_transacao": "t1", "id_contrato": "CTA1-CTR0", "id_conta": "CTA1", "cod_agencia": "0001",
    "tipo_contrato": "CC", "tipo_lancamento": "CREDITO", "valor_lancamento": "100.00",
    "dt_lancamento": "2026-08-20 15:30:00", "dt_processamento": "2026-08-20", "cod_cosif": "1.1.1.00.0",
    "flag_estorno": "false", "id_lote": "LOTE-1",
}


def linha(**alteracoes):
    d = {**BASE, **alteracoes}
    return tuple(d[c] for c in BASE)


def bronze(spark, linhas):
    return tipar_transacoes(spark.createDataFrame(linhas, SCHEMA_ORIGEM), "teste")


def bronze_com_corrompido(spark, linhas_e_corrompido):
    """linhas_e_corrompido: lista de (linha, texto_bruto_ou_None), como o leitor CSV entregaria."""
    from saldo_contrato.transforms.bronze import SCHEMA_ORIGEM_CSV
    dados = [tuple(l) + (c,) for l, c in linhas_e_corrompido]
    return tipar_transacoes(spark.createDataFrame(dados, SCHEMA_ORIGEM_CSV), "teste")


def cosif(spark):
    return tipar_cosif(spark.createDataFrame(COSIF, SCHEMA_COSIF_ORIGEM))
