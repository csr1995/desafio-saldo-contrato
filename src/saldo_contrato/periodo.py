"""Datas de processamento: um dia ou um intervalo (reprocessamento em cascata / backfill)."""
from datetime import date, timedelta


def intervalo(dt_inicio, dt_fim=None):
    """Lista de datas de dt_inicio até dt_fim (inclusive). Sem dt_fim, só dt_inicio."""
    inicio = date.fromisoformat(dt_inicio)
    fim = date.fromisoformat(dt_fim) if dt_fim else inicio
    if fim < inicio:
        raise ValueError(f"dt_fim ({fim}) anterior a dt_processamento ({inicio})")
    return [inicio + timedelta(days=i) for i in range((fim - inicio).days + 1)]
