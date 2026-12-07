"""Logging estruturado (uma linha JSON por evento).

No Glue, o stdout do driver vai para o CloudWatch Logs (continuous logging).
Com JSON, o CloudWatch Logs Insights consegue filtrar e agregar por campo, por
exemplo: fields job, evento, metricas.qtd_rejeitados | filter nivel = "ERROR".
"""
import json
import logging
import sys
from datetime import datetime, timezone


class _JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "nivel": record.levelname,
            "mensagem": record.getMessage(),
        }
        payload.update(getattr(record, "contexto", {}))
        if record.exc_info:
            payload["erro"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


class JobLogger:
    """Logger com contexto fixo (job, run_id, dt_processamento)."""

    def __init__(self, job, **contexto):
        self._base = {"job": job, **contexto}
        self._log = logging.getLogger(f"saldo_contrato.{job}")
        if not self._log.handlers:
            h = logging.StreamHandler(sys.stdout)
            h.setFormatter(_JsonFormatter())
            self._log.addHandler(h)
        self._log.setLevel(logging.INFO)
        self._log.propagate = False

    def _emit(self, nivel, evento, mensagem, **campos):
        ctx = {**self._base, "evento": evento, **campos}
        self._log.log(nivel, mensagem or evento, extra={"contexto": ctx})

    def info(self, evento, mensagem="", **campos):
        self._emit(logging.INFO, evento, mensagem, **campos)

    def warning(self, evento, mensagem="", **campos):
        self._emit(logging.WARNING, evento, mensagem, **campos)

    def error(self, evento, mensagem="", **campos):
        ctx = {**self._base, "evento": evento, **campos}
        self._log.error(mensagem or evento, exc_info=True, extra={"contexto": ctx})
