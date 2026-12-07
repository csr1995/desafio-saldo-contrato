#!/usr/bin/env bash
# Ponto de entrada único do container. Ver docker-compose.yml para os comandos.
set -euo pipefail
cd /workspace

WH="${WAREHOUSE:-/workspace/warehouse}"
COMUM=(--ambiente local --warehouse "$WH")
DATAS=(2026-08-20 2026-08-21 2026-08-22)
# Memória do driver precisa ir no spark-submit (no modo local a JVM já sobe com ela).
# Ajuste DRIVER_MEMORY se o Docker Desktop tiver pouca memória alocada.
SUBMIT=(spark-submit --driver-memory "${DRIVER_MEMORY:-3g}")

verificar_dados() {
  for f in dados/fin_contabilidade_saldo_contrato.csv dados/cosif_dominio.csv; do
    [[ -f "$f" ]] || { echo "ERRO: arquivo $f não encontrado. Copie os CSVs do desafio para ./dados"; exit 1; }
  done
}

etapa() { echo; echo "=================== $* ==================="; }

testes()     { etapa "TESTES UNITÁRIOS"; pytest -q tests; }

pipeline() {
  # Simula a operação diária: um dia por vez, como a Step Function faria a cada lote.
  verificar_dados
  etapa "BRONZE"
  "${SUBMIT[@]}" jobs/bronze_ingestao.py "${COMUM[@]}" \
    --source_path dados/fin_contabilidade_saldo_contrato.csv --cosif_path dados/cosif_dominio.csv
  for dt in "${DATAS[@]}"; do
    etapa "SILVER $dt"; "${SUBMIT[@]}" jobs/silver_qualidade.py "${COMUM[@]}" --dt_processamento "$dt"
    etapa "GOLD $dt";   "${SUBMIT[@]}" jobs/gold_saldos.py      "${COMUM[@]}" --dt_processamento "$dt"
  done
}

reprocessar() {
  # Simula a correção do dia 21. Como o saldo é acumulado e a duplicidade depende do
  # histórico, o 22 também é refeito: UMA execução por camada para o intervalo inteiro.
  etapa "REPROCESSAMENTO EM CASCATA 2026-08-21 a 2026-08-22 (idempotência)"
  "${SUBMIT[@]}" jobs/silver_qualidade.py "${COMUM[@]}" --dt_processamento 2026-08-21 --dt_fim 2026-08-22
  "${SUBMIT[@]}" jobs/gold_saldos.py      "${COMUM[@]}" --dt_processamento 2026-08-21 --dt_fim 2026-08-22
  consultar
}

plano() {
  verificar_dados
  etapa "PLANO DE EXECUÇÃO DO SPARK (broadcast, shuffles, agregação parcial, AQE)"
  DADOS=dados "${SUBMIT[@]}" scripts/plano_execucao.py
}

dimensionamento() {
  etapa "DIMENSIONAMENTO E CUSTO DO GLUE (premissas medidas)"
  python scripts/dimensionamento.py "${@}"
}

breaker() {
  # Demonstra o gate de qualidade: o mesmo dia 21 (7,9% de rejeição) roda com limite de 5%.
  # Quarentena e métricas são gravadas (mesmo conteúdo de antes); a Silver NÃO é publicada.
  etapa "CIRCUIT BREAKER: dia 2026-08-21 com limite de rejeição de 5%"
  if "${SUBMIT[@]}" jobs/silver_qualidade.py "${COMUM[@]}" --dt_processamento 2026-08-21 \
       --limite_rejeicao_pct 5 2>&1 | grep -E '"evento": "(dq_resumo|falha)"|LoteRejeitado' ; then :; fi
  echo
  echo ">> Job barrado de propósito (LoteRejeitado). A Silver de 21 continua a da última publicação."
  echo ">> Na AWS, a Step Function trata esse erro como falha de DADOS: não re-tenta, notifica e libera o lock."
}

consultar()  { etapa "CONSULTAS"; "${SUBMIT[@]}" scripts/consultar.py "${COMUM[@]}"; }
limpar()     { rm -rf "$WH" spark-warehouse metastore_db; echo "warehouse removido"; }
pacote()     { mkdir -p dist && (cd src && zip -qr ../dist/saldo_contrato.zip saldo_contrato -x '*__pycache__*'); echo "dist/saldo_contrato.zip"; }

case "${1:-tudo}" in
  tudo)        limpar; testes; pipeline; consultar ;;
  testes)      testes ;;
  pipeline)    pipeline ;;
  reprocessar) reprocessar ;;
  consultar)   consultar ;;
  limpar)      limpar ;;
  pacote)      pacote ;;
  plano)       plano ;;
  dimensionamento) shift; dimensionamento "$@" ;;
  breaker)     breaker ;;
  shell)       exec bash ;;
  *) echo "Comando desconhecido: $1 (use tudo|testes|pipeline|reprocessar|consultar|plano|dimensionamento|breaker|limpar|pacote|shell)"; exit 1 ;;
esac
