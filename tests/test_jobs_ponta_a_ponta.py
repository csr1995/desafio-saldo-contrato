"""Teste de integração: os três jobs de ponta a ponta, com dados sintéticos pequenos."""
import csv
import os

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import harness_jobs as H
from helpers import BASE, COSIF
from saldo_contrato import config


# A amostra sintética tem rejeição alta de propósito; o breaker tem teste próprio.
SEM_LIMITE = ("--limite_rejeicao_pct", "100")


def _csv(caminho, cabecalho, linhas):
    with open(caminho, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cabecalho)
        w.writerows(linhas)


def _linha(**alt):
    d = {**BASE, **alt}
    return [d[c] for c in BASE]


@pytest.fixture()
def ambiente(tmp_path, spark):
    spark.stop()  # os jobs criam e encerram a própria sessão
    desfazer = H.Armazenamento(str(tmp_path / "lake")).instalar()
    dados = tmp_path / "dados"
    dados.mkdir()
    _csv(dados / "cosif.csv", ["cod_cosif", "descricao", "natureza", "tipo_contrato_associado"], COSIF)
    linhas = [
        _linha(id_transacao="a1"),
        _linha(id_transacao="dup"), _linha(id_transacao="dup", valor_lancamento="9.00"),    # R03 no dia 20
        _linha(id_transacao="neg", valor_lancamento="-3.00"),                                # R05
        _linha(id_transacao="a2", tipo_lancamento="TARIFA", valor_lancamento="10.00",
               dt_lancamento="2026-08-21 08:00:00", dt_processamento="2026-08-21"),
        _linha(id_transacao="a1", dt_lancamento="2026-08-21 09:00:00", dt_processamento="2026-08-21"),  # R04
        _linha(id_transacao="dup", valor_lancamento="9.00",                                  # correção aceita
               dt_lancamento="2026-08-21 10:00:00", dt_processamento="2026-08-21"),
    ]
    _csv(dados / "tx.csv", list(BASE), linhas)
    yield dados
    SparkSession.builder.getOrCreate().stop()
    desfazer()


def _ler(tabela):
    s = H.criar_spark_teste("leitura")
    return s.table(tabela)


def test_pipeline_diario_e_reprocessamento_em_cascata(ambiente):
    H.rodar_job("bronze_ingestao", "--source_path", str(ambiente / "tx.csv"), "--cosif_path", str(ambiente / "cosif.csv"))
    for dt in ("2026-08-20", "2026-08-21"):
        H.rodar_job("silver_qualidade", "--dt_processamento", dt, *SEM_LIMITE)
        H.rodar_job("gold_saldos", "--dt_processamento", dt)

    def saldos():
        g = _ler(config.TB_GOLD_SALDO_CONTRATO)
        return {(str(r.dt_referencia), r.id_contrato): str(r.saldo_final) for r in g.collect()}

    dia_a_dia = saldos()
    # 20: a1 (+100). 21: a2 (-10) e a correção "dup" (+9); a1 repetido vai para quarentena (R04).
    assert dia_a_dia == {("2026-08-20", "CTA1-CTR0"): "100.00", ("2026-08-21", "CTA1-CTR0"): "99.00"}

    q = _ler(config.TB_QUARENTENA)
    motivos = {(r.id_transacao, str(r.dt_processamento)): sorted(r.dq_motivos) for r in q.collect()}
    assert motivos[("a1", "2026-08-21")] == ["R04_DUPLICIDADE_HIST"]
    assert motivos[("neg", "2026-08-20")] == ["R05_VALOR_NAO_POSITIVO"]

    recon = _ler(config.TB_GOLD_RECONCILIACAO).where(~F.col("conservacao_ok")).count()
    assert recon == 0

    # Reprocessar 20 a 21 numa única execução por camada: mesmo resultado (idempotência + backfill).
    H.rodar_job("silver_qualidade", "--dt_processamento", "2026-08-20", "--dt_fim", "2026-08-21", *SEM_LIMITE)
    H.rodar_job("gold_saldos", "--dt_processamento", "2026-08-20", "--dt_fim", "2026-08-21")
    assert saldos() == dia_a_dia
    assert _ler(config.TB_SILVER).count() == 3
    # Manifesto: uma linha por data a cada publicação (2 diárias + 2 do reprocessamento)
    pub = _ler(config.TB_GOLD_PUBLICACAO)
    assert pub.count() == 4 and {r.status for r in pub.collect()} == {"PUBLICADO"}   # a1 (20), a2 e a correção "dup" (21): nada duplicado


def test_gold_recusa_lacuna_de_snapshot(ambiente):
    H.rodar_job("bronze_ingestao", "--source_path", str(ambiente / "tx.csv"), "--cosif_path", str(ambiente / "cosif.csv"))
    H.rodar_job("silver_qualidade", "--dt_processamento", "2026-08-20", "--dt_fim", "2026-08-21", *SEM_LIMITE)
    H.rodar_job("gold_saldos", "--dt_processamento", "2026-08-20")
    # Pular um dia: Gold de 22 sem snapshot de 21 tem de falhar (e Silver de 22 nem existe).
    with pytest.raises(Exception, match="Silver ausente"):
        H.rodar_job("gold_saldos", "--dt_processamento", "2026-08-22")


def test_circuit_breaker_barra_o_lote_mas_grava_a_quarentena(ambiente):
    H.rodar_job("bronze_ingestao", "--source_path", str(ambiente / "tx.csv"), "--cosif_path", str(ambiente / "cosif.csv"))
    with pytest.raises(Exception, match="LoteRejeitado|acima do limite"):
        H.rodar_job("silver_qualidade", "--dt_processamento", "2026-08-20")
    assert _ler(config.TB_QUARENTENA).count() == 3          # gravada para investigação
    with pytest.raises(Exception):
        _ler(config.TB_SILVER)                              # Silver NÃO publicada
