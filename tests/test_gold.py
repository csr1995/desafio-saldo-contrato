from datetime import date
from decimal import Decimal

from helpers import bronze, cosif, linha
from saldo_contrato.transforms.gold import (
    checar_integridade, com_valor_assinado, reconciliacao_agencia, saldo_contrato,
)
from saldo_contrato.transforms.silver import classificar, separar

VAZIO = "id_contrato string, id_conta string, cod_agencia string, tipo_contrato string, saldo_final decimal(20,2)"
D20, D21, D22 = date(2026, 8, 20), date(2026, 8, 21), date(2026, 8, 22)


def _silver(spark, linhas):
    df = classificar(bronze(spark, linhas), cosif(spark), spark.createDataFrame([], "id_transacao string"))
    return separar(df, "r")[0]


def _saldos(df):
    return {(str(r.dt_referencia), r.id_contrato): r.saldo_final for r in df.collect()}


def test_regra_de_sinal(spark):
    s = _silver(spark, [
        linha(id_transacao="c", tipo_lancamento="CREDITO"),
        linha(id_transacao="d", tipo_lancamento="DEBITO"),
        linha(id_transacao="e", tipo_lancamento="CREDITO", flag_estorno="true"),
        linha(id_transacao="j1", tipo_lancamento="JUROS", tipo_contrato="CC"),
        linha(id_transacao="j2", tipo_lancamento="JUROS", tipo_contrato="CDB", cod_cosif="1.3.1.00.0"),
    ])
    v = {r.id_transacao: r.valor_assinado for r in com_valor_assinado(s).collect()}
    assert v == {"c": Decimal("100.00"), "d": Decimal("-100.00"), "e": Decimal("-100.00"),
                 "j1": Decimal("-100.00"), "j2": Decimal("100.00")}


def test_saldo_acumulado_com_carry_forward(spark):
    abertura = spark.createDataFrame(
        [("CTA1-CTR0", "CTA1", "0001", "CC", Decimal("50.00")),
         ("CTA9-CTR0", "CTA9", "0001", "CC", Decimal("30.00"))], VAZIO)
    s = _silver(spark, [linha(), linha(id_transacao="t2", tipo_lancamento="TARIFA", valor_lancamento="10.00")])
    snap = saldo_contrato(s, abertura, [D20], "r")
    assert _saldos(snap) == {("2026-08-20", "CTA1-CTR0"): Decimal("140.00"),   # 50 + 100 - 10
                             ("2026-08-20", "CTA9-CTR0"): Decimal("30.00")}    # sem movimento
    for linha_integ in checar_integridade(s, abertura, snap):
        assert linha_integ["dif_movimento"] == linha_integ["dif_saldo_anterior"] == linha_integ["dif_equacao_saldo"] == 0


def _tres_dias(spark):
    return _silver(spark, [
        linha(id_transacao="a1", dt_lancamento="2026-08-20 10:00:00", dt_processamento="2026-08-20"),
        linha(id_transacao="b1", id_contrato="CTA2-CTR0", id_conta="CTA2", valor_lancamento="40.00",
              tipo_lancamento="DEBITO", dt_lancamento="2026-08-20 11:00:00", dt_processamento="2026-08-20"),
        linha(id_transacao="a2", tipo_lancamento="TARIFA", valor_lancamento="5.00",
              dt_lancamento="2026-08-21 09:00:00", dt_processamento="2026-08-21"),
        linha(id_transacao="c3", id_contrato="CTA3-CTR0", id_conta="CTA3", valor_lancamento="7.00",
              dt_lancamento="2026-08-22 09:00:00", dt_processamento="2026-08-22"),
        linha(id_transacao="a3", valor_lancamento="1.00", flag_estorno="true",
              dt_lancamento="2026-08-22 10:00:00", dt_processamento="2026-08-22"),
    ])


def test_backfill_em_uma_execucao_igual_ao_dia_a_dia(spark):
    """Reprocessar 3 dias de uma vez precisa dar exatamente o mesmo que 3 execuções diárias."""
    silver = _tres_dias(spark)

    de_uma_vez = _saldos(saldo_contrato(silver, spark.createDataFrame([], VAZIO), [D20, D21, D22], "r"))

    dia_a_dia, abertura = {}, spark.createDataFrame([], VAZIO)
    for d in (D20, D21, D22):
        snap = saldo_contrato(silver.where(f"dt_processamento = '{d}'"), abertura, [d], "r")
        dia_a_dia.update(_saldos(snap))
        abertura = snap.select("id_contrato", "id_conta", "cod_agencia", "tipo_contrato", "saldo_final")

    assert de_uma_vez == dia_a_dia
    assert de_uma_vez[("2026-08-22", "CTA1-CTR0")] == Decimal("94.00")   # 100 - 5 - 1 (estorno de crédito)
    assert de_uma_vez[("2026-08-21", "CTA2-CTR0")] == Decimal("-40.00")  # carry forward
    assert ("2026-08-21", "CTA3-CTR0") not in de_uma_vez                   # contrato só existe a partir do 22


def test_integridade_por_data_no_intervalo(spark):
    silver = _tres_dias(spark)
    abertura = spark.createDataFrame([], VAZIO)
    integ = checar_integridade(silver, abertura, saldo_contrato(silver, abertura, [D20, D21, D22], "r"))
    assert [l["dt_referencia"] for l in integ] == ["2026-08-20", "2026-08-21", "2026-08-22"]
    assert all(l["dif_movimento"] == l["dif_saldo_anterior"] == l["dif_equacao_saldo"] == 0 for l in integ)


def test_reconciliacao_conserva_registros(spark):
    linhas = [linha(), linha(id_transacao="t2", valor_lancamento="0")]
    b = bronze(spark, linhas)
    v, q = separar(classificar(b, cosif(spark), spark.createDataFrame([], "id_transacao string")), "r")
    r = reconciliacao_agencia(v, q, b, "r").first()
    assert (r.qtd_bronze, r.qtd_silver, r.qtd_quarentena, r.conservacao_ok) == (2, 1, 1, True)
