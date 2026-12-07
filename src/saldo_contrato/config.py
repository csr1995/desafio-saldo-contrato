"""Configuração central do pipeline.

Tudo que é regra de negócio parametrizável fica aqui (e não espalhado no código),
para que uma mudança de premissa seja um diff de uma linha, revisável e testável.
"""

# ---------------------------------------------------------------------------
# Catálogo e tabelas
# ---------------------------------------------------------------------------
# O nome do catálogo é o mesmo local e na AWS ("lake"). Só muda a implementação
# (HadoopCatalog local x GlueCatalog na AWS), então o SQL dos jobs é idêntico.
CATALOGO = "lake"

TB_COSIF = f"{CATALOGO}.ref.cosif_dominio"
TB_BRONZE = f"{CATALOGO}.bronze.fin_contabilidade_saldo_contrato"
TB_SILVER = f"{CATALOGO}.silver.fin_contabilidade_saldo_contrato"
TB_QUARENTENA = f"{CATALOGO}.silver.fin_contabilidade_quarentena"
TB_DQ_METRICAS = f"{CATALOGO}.silver.dq_metricas"
TB_GOLD_SALDO_CONTRATO = f"{CATALOGO}.gold.saldo_contrato_diario"
TB_GOLD_SALDO_CONTA = f"{CATALOGO}.gold.saldo_conta_diario"
TB_GOLD_COSIF = f"{CATALOGO}.gold.classificacao_cosif_diaria"
TB_GOLD_RECONCILIACAO = f"{CATALOGO}.gold.reconciliacao_agencia_diaria"
# Manifesto de publicação: uma linha por data publicada, gravada DEPOIS das 4 tabelas Gold,
# com o snapshot Iceberg de cada uma. É o que torna a publicação atômica para quem consome.
TB_GOLD_PUBLICACAO = f"{CATALOGO}.gold.controle_publicacao"
TABELAS_GOLD = [TB_GOLD_SALDO_CONTRATO, TB_GOLD_SALDO_CONTA, TB_GOLD_COSIF, TB_GOLD_RECONCILIACAO]

# Propriedades comuns a todas as tabelas Iceberg (exigência: Iceberg V3).
ICEBERG_TBLPROPERTIES = {
    "format-version": "3",
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.distribution-mode": "hash",
    "write.target-file-size-bytes": str(256 * 1024 * 1024),
}

# ---------------------------------------------------------------------------
# Contrato de dados
# ---------------------------------------------------------------------------
CAMPOS_OBRIGATORIOS = [
    "id_transacao", "id_contrato", "id_conta", "cod_agencia", "tipo_contrato",
    "tipo_lancamento", "valor_lancamento", "dt_lancamento", "dt_processamento",
    "cod_cosif", "flag_estorno", "id_lote",
]

TIPOS_CONTRATO = ["CC", "POUP", "CDB", "LCI", "CONSORCIO", "SEGURO"]
TIPOS_LANCAMENTO = ["DEBITO", "CREDITO", "TARIFA", "JUROS", "IOF"]

# ---------------------------------------------------------------------------
# Regra de sinal (PREMISSA, ver docs/03_PREMISSAS_E_INCONSISTENCIAS.md)
# ---------------------------------------------------------------------------
# O enunciado não define o sinal de cada tipo de lançamento. Premissa adotada,
# do ponto de vista do saldo do cliente no contrato:
#   CREDITO soma, DEBITO/TARIFA/IOF subtraem.
#   JUROS depende do produto: em investimento (POUP, CDB, LCI) é rendimento
#   creditado; nos demais é encargo debitado.
#   Estorno (flag_estorno = true) inverte o sinal do lançamento original.
SINAL_POR_LANCAMENTO = {
    "CREDITO": 1,
    "DEBITO": -1,
    "TARIFA": -1,
    "IOF": -1,
}
CONTRATOS_JUROS_CREDOR = ["POUP", "CDB", "LCI"]

# ---------------------------------------------------------------------------
# Qualidade de dados
# ---------------------------------------------------------------------------
# Janela (em dias) em que a unicidade de id_transacao é verificada contra o
# histórico. Ver trade-off em docs/01 (unicidade global x custo).
LOOKBACK_UNICIDADE_DIAS = 30

# Circuit breaker: se o percentual de registros rejeitados no lote passar
# deste limite, a Silver NÃO é publicada e o job falha (o lote provavelmente
# está corrompido e publicar saldo com ele seria pior que atrasar).
LIMITE_REJEICAO_PCT = 20.0
