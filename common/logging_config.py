"""
EDB022 - Atividade 8 - configuracao de logs estruturados.

Cada componente (producer, consumer, monitor de fila) usa `get_logger(nome)`
para obter um logger que escreve em dois lugares:

  - console, em texto legivel (para acompanhar a execucao ao vivo);
  - logs/<nome>.log, em JSON lines (uma linha por evento), para depois
    filtrar/agregar com jq, grep, pandas, etc.

Uso:
    from common.logging_config import get_logger, log_event
    import logging

    logger = get_logger("producer")
    log_event(logger, logging.INFO, "mensagens_enviadas", total=918, topico="edb022.reclamacoes")

    # console: 14:03:10 [INFO   ] producer   mensagens_enviadas | total=918 topico=edb022.reclamacoes
    # arquivo: {"timestamp": "...", "level": "INFO", "component": "producer",
    #           "message": "mensagens_enviadas", "total": 918, "topico": "edb022.reclamacoes"}
"""
import json
import logging
import os
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

LOG_DIR = os.environ.get("LOG_DIR", "logs")
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
LOG_MAX_BYTES = int(os.environ.get("LOG_MAX_BYTES", str(2_000_000)))
LOG_BACKUP_COUNT = int(os.environ.get("LOG_BACKUP_COUNT", "3"))


class JsonFormatter(logging.Formatter):
    """Uma linha de JSON por evento, com os campos extras de `log_event`
    (via `extra={"event_data": {...}}`) promovidos ao nivel raiz do objeto."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "component": record.name,
            "message": record.getMessage(),
        }
        event_data = getattr(record, "event_data", None)
        if event_data:
            payload.update(event_data)
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


class HumanFormatter(logging.Formatter):
    """Formato compacto para acompanhar a execucao no terminal."""

    def format(self, record: logging.LogRecord) -> str:
        base = (
            f"{self.formatTime(record, '%H:%M:%S')} "
            f"[{record.levelname:<7}] {record.name:<16} {record.getMessage()}"
        )
        event_data = getattr(record, "event_data", None)
        if event_data:
            base += " | " + " ".join(f"{k}={v}" for k, v in event_data.items())
        return base


def get_logger(name: str, filename: str | None = None) -> logging.Logger:
    """Cria (ou reaproveita) um logger configurado com console + arquivo JSON."""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger  # ja configurado (evita handlers duplicados)

    logger.setLevel(LOG_LEVEL)
    logger.propagate = False

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(HumanFormatter())
    logger.addHandler(console_handler)

    os.makedirs(LOG_DIR, exist_ok=True)
    file_path = os.path.join(LOG_DIR, filename or f"{name}.log")
    file_handler = RotatingFileHandler(
        file_path, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUP_COUNT, encoding="utf-8"
    )
    file_handler.setFormatter(JsonFormatter())
    logger.addHandler(file_handler)

    return logger


def log_event(logger: logging.Logger, level: int, message: str, **event_data):
    """Loga `message` com campos estruturados adicionais (event_data)."""
    logger.log(level, message, extra={"event_data": event_data})
