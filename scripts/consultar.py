"""Consultas de demonstração (usar na apresentação). Uso: spark-submit scripts/consultar.py --ambiente local"""
from saldo_contrato import config
from saldo_contrato.runtime import criar_spark, ler_argumentos

args = ler_argumentos([])
spark = criar_spark("consultar", args["ambiente"], args["warehouse"])

consultas = {
    "Métricas de DQ por dia": f"""
        SELECT dt_processamento, regra, qtd_registros, pct_lote, valor_afetado
        FROM {config.TB_DQ_METRICAS} ORDER BY dt_processamento, regra""",
    "Conservação Bronze = Silver + Quarentena": f"""
        SELECT dt_referencia, SUM(qtd_bronze) bronze, SUM(qtd_silver) silver, SUM(qtd_quarentena) quarentena,
               BOOL_AND(conservacao_ok) ok, SUM(total_creditos) creditos, SUM(total_debitos) debitos
        FROM {config.TB_GOLD_RECONCILIACAO} GROUP BY dt_referencia ORDER BY 1""",
    "Invariante: cada id_transacao entra no saldo no máximo uma vez": f"""
        SELECT COUNT(*) AS linhas_silver, COUNT(DISTINCT id_transacao) AS ids_distintos
        FROM {config.TB_SILVER}""",
    "Saldo total por dia (deve bater com o README)": f"""
        SELECT dt_referencia, COUNT(*) AS contratos, SUM(movimento_liquido) AS movimento, SUM(saldo_final) AS saldo
        FROM {config.TB_GOLD_SALDO_CONTRATO} GROUP BY dt_referencia ORDER BY dt_referencia""",
    "Saldo por contrato (amostra)": f"""
        SELECT * FROM {config.TB_GOLD_SALDO_CONTRATO}
        WHERE dt_referencia = DATE'2026-08-22' ORDER BY id_contrato LIMIT 10""",
    "Saldo por conta (amostra)": f"""
        SELECT * FROM {config.TB_GOLD_SALDO_CONTA}
        WHERE dt_referencia = DATE'2026-08-22' ORDER BY id_conta LIMIT 10""",
    "Formato Iceberg (deve ser 3)": f"SHOW TBLPROPERTIES {config.TB_GOLD_SALDO_CONTRATO} ('format-version')",
    "Manifesto de publicação (última publicação de cada data)": f"""
        SELECT dt_referencia, _run_id, status, dt_publicacao, snapshots
        FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY dt_referencia ORDER BY dt_publicacao DESC) AS rn
              FROM {config.TB_GOLD_PUBLICACAO}) WHERE rn = 1 ORDER BY dt_referencia""",
    "Snapshots Iceberg da Silver (time travel/auditoria)": f"""
        SELECT committed_at, snapshot_id, operation FROM {config.TB_SILVER}.snapshots ORDER BY committed_at""",
}
for titulo, sql in consultas.items():
    print(f"\n=== {titulo} ===")
    spark.sql(sql).show(50, truncate=False)

# Leitura consistente, como um consumidor faria: as 4 tabelas Gold exatamente no snapshot
# registrado na última publicação do dia 22, mesmo que outro reprocessamento esteja gravando agora.
ultima = spark.sql(f"""SELECT snapshots FROM {config.TB_GOLD_PUBLICACAO}
                       WHERE dt_referencia = DATE'2026-08-22' ORDER BY dt_publicacao DESC LIMIT 1""").first()
if ultima and ultima[0].get("saldo_contrato_diario"):
    snap = ultima[0]["saldo_contrato_diario"]
    print(f"\n=== Leitura consistente via manifesto: saldo_contrato_diario VERSION AS OF {snap} ===")
    spark.sql(f"""SELECT dt_referencia, COUNT(*) AS contratos, SUM(saldo_final) AS saldo
                  FROM {config.TB_GOLD_SALDO_CONTRATO} VERSION AS OF {snap}
                  WHERE dt_referencia = DATE'2026-08-22' GROUP BY dt_referencia""").show(truncate=False)
spark.stop()
