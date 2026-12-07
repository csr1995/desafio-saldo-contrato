from helpers import bronze, cosif, linha
from saldo_contrato.transforms.silver import classificar, metricas, separar


def _motivos(spark, linhas, historico=None):
    hist = spark.createDataFrame([(i,) for i in (historico or [])], "id_transacao string")
    df = classificar(bronze(spark, linhas), cosif(spark), hist)
    return {r.id_transacao: (sorted(r.dq_motivos), sorted(r.dq_alertas)) for r in df.collect()}


def test_registro_valido(spark):
    assert _motivos(spark, [linha()])["t1"] == ([], [])


def test_lancamento_no_mesmo_dia_com_hora_nao_e_data_incoerente(spark):
    # Pegadinha: comparar TIMESTAMP com DATE rejeitaria isto (15:30 > 00:00).
    assert _motivos(spark, [linha(dt_lancamento="2026-08-20 23:59:00")])["t1"][0] == []


def test_data_futura(spark):
    assert "R06_DATA_INCOERENTE" in _motivos(spark, [linha(dt_lancamento="2026-08-22 08:00:00")])["t1"][0]


def test_valor_zero_e_negativo(spark):
    m = _motivos(spark, [linha(id_transacao="a", valor_lancamento="0"),
                         linha(id_transacao="b", valor_lancamento="-10.00")])
    assert "R05_VALOR_NAO_POSITIVO" in m["a"][0] and "R05_VALOR_NAO_POSITIVO" in m["b"][0]


def test_duplicidade_no_lote_reprova_todas_as_ocorrencias(spark):
    df = classificar(bronze(spark, [linha(), linha(valor_lancamento="5.00")]), cosif(spark),
                     spark.createDataFrame([], "id_transacao string"))
    assert all("R03_DUPLICIDADE_LOTE" in r.dq_motivos for r in df.collect())


def test_duplicidade_historica(spark):
    assert "R04_DUPLICIDADE_HIST" in _motivos(spark, [linha()], historico=["t1"])["t1"][0]


def test_cosif_inexistente_e_alerta_de_incompatibilidade(spark):
    m = _motivos(spark, [linha(id_transacao="a", cod_cosif="9.9.9.99.9"),
                         linha(id_transacao="b", cod_cosif="1.3.1.00.0")])
    assert "R07_COSIF_INEXISTENTE" in m["a"][0]
    assert m["b"] == ([], ["A01_COSIF_X_TIPO_CONTRATO"])


def test_completude_e_multiplos_motivos(spark):
    m = _motivos(spark, [linha(id_conta="", valor_lancamento="-1")])
    assert m["t1"][0] == ["R01_COMPLETUDE", "R05_VALOR_NAO_POSITIVO"]


def test_dominio_invalido(spark):
    assert "R08_DOMINIO_INVALIDO" in _motivos(spark, [linha(tipo_lancamento="PIX")])["t1"][0]


def test_conservacao_e_metricas(spark):
    linhas = [linha(), linha(id_transacao="t2", valor_lancamento="0"), linha(id_transacao="t3")]
    df = classificar(bronze(spark, linhas), cosif(spark), spark.createDataFrame([], "id_transacao string"))
    v, q = separar(df, "r")
    assert v.count() + q.count() == 3
    met = {r.regra: r.qtd_registros for r in metricas(df, "2026-08-20", "r").collect()}
    assert met["TOTAL_VALIDOS"] == 2 and met["TOTAL_QUARENTENA"] == 1


def test_correcao_reenviada_em_lote_posterior_e_aceita(spark):
    """Dia 1: o ID chega duplicado e TODAS as ocorrências vão para a quarentena.
    Dia 2: o produtor reenvia a versão corrigida com o mesmo ID. Ela precisa entrar no saldo,
    porque o ID nunca foi aprovado. Só ID já APROVADO conta como duplicidade histórica."""
    vazio = spark.createDataFrame([], "id_transacao string")
    dia1 = classificar(bronze(spark, [linha(), linha(valor_lancamento="5.00")]), cosif(spark), vazio)
    aprovados_dia1, _ = separar(dia1, "r")
    assert aprovados_dia1.count() == 0

    dia2 = classificar(bronze(spark, [linha(dt_processamento="2026-08-21", dt_lancamento="2026-08-21 09:00:00")]),
                       cosif(spark), aprovados_dia1.select("id_transacao"))
    assert dia2.first().dq_motivos == []


def test_copia_exata_mantem_uma_e_conflito_reprova_todas(spark):
    vazio = spark.createDataFrame([], "id_transacao string")
    df = classificar(bronze(spark, [linha(id_transacao="c"), linha(id_transacao="c"), linha(id_transacao="c")]),
                     cosif(spark), vazio)
    motivos = sorted(tuple(r.dq_motivos) for r in df.collect())
    assert motivos == [(), ("R10_COPIA_EXATA",), ("R10_COPIA_EXATA",)]   # uma segue, cópias retidas

    df = classificar(bronze(spark, [linha(id_transacao="x"), linha(id_transacao="x", valor_lancamento="1.00")]),
                     cosif(spark), vazio)
    assert all(r.dq_motivos == ["R03_DUPLICIDADE_LOTE"] for r in df.collect())


def test_linha_malformada_vai_para_quarentena(spark):
    from helpers import bronze_com_corrompido
    df = classificar(bronze_com_corrompido(spark, [(linha(), "t1,...,campo_a_mais")]), cosif(spark),
                     spark.createDataFrame([], "id_transacao string"))
    assert "R09_LINHA_MALFORMADA" in df.first().dq_motivos
