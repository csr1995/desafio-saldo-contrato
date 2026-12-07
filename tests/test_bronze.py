from helpers import BASE, bronze, linha


def test_tipagem_ok(spark):
    r = bronze(spark, [linha()]).first()
    assert str(r.valor_lancamento) == "100.00"
    assert r.flag_estorno is False
    assert r._erros_conversao == []


def test_vazio_vira_nulo_sem_erro_de_conversao(spark):
    r = bronze(spark, [linha(id_conta="  ")]).first()
    assert r.id_conta is None
    assert r._erros_conversao == []


def test_valor_invalido_registra_erro_de_conversao(spark):
    r = bronze(spark, [linha(valor_lancamento="12,50", flag_estorno="S")]).first()
    assert r.valor_lancamento is None and r.flag_estorno is None
    assert sorted(r._erros_conversao) == ["flag_estorno", "valor_lancamento"]


def test_hash_sha256_igual_para_conteudo_igual(spark):
    rs = bronze(spark, [linha(), linha(), linha(valor_lancamento="5.00")]).collect()
    assert rs[0]._hash_registro == rs[1]._hash_registro != rs[2]._hash_registro
    assert len(rs[0]._hash_registro) == 64


def test_csv_linha_malformada_e_cabecalho_fora_do_contrato(spark, tmp_path):
    import pytest
    from saldo_contrato.transforms.bronze import SCHEMA_ORIGEM_CSV, ler_csv, tipar_transacoes
    cab = ",".join(BASE)
    boa = ",".join(BASE.values())
    (tmp_path / "ok.csv").write_text(f"{cab}\n{boa}\n{boa},campo_a_mais\nt9,so,tres\n")
    rs = tipar_transacoes(ler_csv(spark, str(tmp_path / "ok.csv"), SCHEMA_ORIGEM_CSV), "r").collect()
    assert [r._registro_corrompido is not None for r in rs] == [False, True, True]

    trocado = ",".join(reversed(list(BASE)))
    (tmp_path / "trocado.csv").write_text(f"{trocado}\n{boa}\n")
    # count() puro NÃO serve: o Spark poda as colunas e nem lê o cabeçalho. Precisa ler as colunas.
    assert ler_csv(spark, str(tmp_path / "trocado.csv"), SCHEMA_ORIGEM_CSV).count() == 1
    with pytest.raises(Exception, match="conform"):
        tipar_transacoes(ler_csv(spark, str(tmp_path / "trocado.csv"), SCHEMA_ORIGEM_CSV), "r").cache().count()


def test_parquet_sem_coluna_do_contrato_falha(spark, tmp_path):
    import pytest
    from saldo_contrato.transforms.bronze import FormatoOrigemInvalido, ler_parquet_contrato
    spark.createDataFrame([("x",)], "id_transacao string").write.parquet(str(tmp_path / "p"))
    with pytest.raises(FormatoOrigemInvalido, match="ausentes"):
        ler_parquet_contrato(spark, str(tmp_path / "p"))
