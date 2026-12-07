"""Calculadora de dimensionamento e custo dos jobs Glue, com premissas explícitas.

Uso:  docker compose run --rm app dimensionamento
      python scripts/dimensionamento.py --transacoes 300e6 --preco-dpu-hora 0.44

Método (o mesmo que se defende na banca):
  1. Volume que cada job processa por dia (linhas).
  2. Vazão por vCPU MEDIDA no benchmark local (scripts/benchmark no docs/05), com desconto
     conservador: medida em 2 cores físicos e dividida como se fossem 4 vCPUs.
  3. vCPU-segundos = linhas / vazão.  Workers = vCPU-segundos / (vCPU por worker x tempo-alvo),
     arredondado para cima, + 1 worker do driver, x margem de segurança.
  4. Custo = workers x DPU por worker x horas x preço do DPU-hora (cobrança por segundo,
     mínimo de 1 minuto por execução, Glue 2.0+).
  5. Checagem de memória: o dado do job em Parquet cabe na memória dos executores para o cache?

Os números são PONTO DE PARTIDA. Fecham-se com benchmark em 10%, 50% e 100% do volume real,
olhando no Spark UI tempo por stage, spill e skew.
"""
import argparse
import math

# Tipos de worker do Glue (vCPU, memória GB, DPU)
WORKERS = {
    "G.1X": (4, 16, 1),
    "G.2X": (8, 32, 2),
    "G.4X": (16, 64, 4),
}

# Medidas do dataset do desafio (docs/05): bytes por linha
BYTES_LINHA_CSV = 157.5
BYTES_LINHA_PARQUET_ZSTD = 33.9

# Vazão conservadora por vCPU (linhas/s), medida no benchmark local com 1 milhão de linhas
VAZAO = {"bronze": 18_000, "silver": 11_000, "gold": 14_000}
# Leitura só da coluna id_transacao no lookback de unicidade: NÃO medida, premissa a validar
VAZAO_SCAN_IDS = 150_000


def calcular(a):
    tx = a.transacoes
    contratos = a.contas * a.contratos_por_conta
    ids_lookback = tx * a.lookback_dias

    jobs = [
        # nome, linhas "pesadas", vCPU-s extras, tempo-alvo (min), o que domina
        ("bronze", tx, 0, a.alvo_bronze, "leitura do lote + tipagem + escrita"),
        ("silver", tx, ids_lookback / VAZAO_SCAN_IDS, a.alvo_silver,
         f"window por id + semi-join com {a.lookback_dias} dias de IDs aprovados"),
        ("gold", tx + contratos, 0, a.alvo_gold, "grade de contratos (snapshot) + movimento + window"),
    ]
    vcpu_w, mem_w, dpu_w = WORKERS[a.tipo_worker]
    print(f"\nPremissas: {tx/1e6:,.0f} mi transações/dia, {contratos/1e6:,.0f} mi contratos, "
          f"worker {a.tipo_worker} ({vcpu_w} vCPU, {mem_w} GB, {dpu_w} DPU), "
          f"US$ {a.preco_dpu_hora}/DPU-hora, margem {a.margem}x")
    print(f"Volume do lote: {tx*BYTES_LINHA_CSV/1e9:,.1f} GB em CSV, "
          f"{tx*BYTES_LINHA_PARQUET_ZSTD/1e9:,.1f} GB em Parquet zstd\n")

    cab = f"{'job':8s} {'linhas':>10s} {'vCPU-s':>10s} {'alvo':>6s} {'workers':>8s} {'DPU-h':>7s} {'US$/dia':>8s}  domina"
    print(cab)
    print("-" * len(cab) + "-" * 40)
    total_dpuh, total_min = 0, 0
    resultado = {}
    for nome, linhas, extra, alvo_min, domina in jobs:
        vcpu_s = linhas / VAZAO[nome] + extra
        executores = math.ceil(vcpu_s / (vcpu_w * alvo_min * 60))
        workers = math.ceil((executores + 1) * a.margem)          # +1 = driver
        horas = max(alvo_min, 1) / 60                               # mínimo de 1 minuto
        dpuh = workers * dpu_w * horas
        total_dpuh += dpuh
        total_min += alvo_min
        resultado[nome] = workers
        print(f"{nome:8s} {linhas/1e6:>9,.0f}M {vcpu_s:>10,.0f} {alvo_min:>4d}mn {workers:>8d} "
              f"{dpuh:>7.1f} {dpuh*a.preco_dpu_hora:>8.2f}  {domina}")

    custo_dia = total_dpuh * a.preco_dpu_hora
    print(f"\nTotal: {total_min} min de processamento, {total_dpuh:.1f} DPU-hora/dia, "
          f"US$ {custo_dia:,.2f}/dia, US$ {custo_dia*30:,.0f}/mês")
    print(f"SLA: {total_min} min + ~1 min de partida por job, contra a meta de 60 min e a janela de 4 h.")

    silver_gb = tx * BYTES_LINHA_PARQUET_ZSTD / 1e9
    mem_util = (resultado["silver"] - 1) * mem_w * 0.5   # ~50% da memória do executor para storage/execução
    print(f"Cache da Silver: ~{silver_gb:,.0f} GB em Parquet, ~{silver_gb*4:,.0f} GB descomprimido em memória "
          f"(estimativa 4x) contra ~{mem_util:,.0f} GB úteis; MEMORY_AND_DISK cobre o excedente.")
    print("\nAtenção: o lookback de unicidade lê "
          f"{ids_lookback/1e9:,.0f} bi de IDs por dia e domina o custo da Silver. "
          "Reduzir a janela ou usar o índice bucketizado (docs/04) é a primeira otimização a medir.")
    return resultado, custo_dia


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--transacoes", type=float, default=300e6)
    p.add_argument("--contas", type=float, default=80e6)
    p.add_argument("--contratos-por-conta", type=float, default=4)
    p.add_argument("--lookback-dias", type=int, default=30)
    p.add_argument("--tipo-worker", default="G.2X", choices=WORKERS)
    p.add_argument("--preco-dpu-hora", type=float, default=0.44,
                   help="US$ 0,44 = Glue 5.1 em us-east-1. Conferir sa-east-1 na calculadora da AWS.")
    p.add_argument("--margem", type=float, default=1.5, help="margem de segurança sobre os workers")
    p.add_argument("--alvo-bronze", type=int, default=10, help="minutos")
    p.add_argument("--alvo-silver", type=int, default=20, help="minutos")
    p.add_argument("--alvo-gold", type=int, default=20, help="minutos")
    calcular(p.parse_args())


if __name__ == "__main__":
    main()
