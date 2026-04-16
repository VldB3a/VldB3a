"""
Logging structuré JSON via structlog.

Usage dans n'importe quel module :
    from src.monitoring.logger import get_logger
    log = get_logger(__name__)
    log.info("token_detected", mint="...", liquidity_usd=12000)

Chaque entrée de log inclut automatiquement :
  - timestamp ISO-8601
  - level
  - logger (nom du module)
  - tous les kwargs passés en paramètres
"""

from __future__ import annotations

import logging
import logging.handlers
import sys
from pathlib import Path
from typing import Any

import structlog


def setup_logging(
    level: str = "INFO",
    log_file: str | None = None,
    max_bytes: int = 10_485_760,
    backup_count: int = 5,
    fmt: str = "json",
) -> None:
    """
    Initialise structlog + le logging standard Python.

    Doit être appelée UNE SEULE FOIS au démarrage (dans main.py).

    Args:
        level:        Niveau de log ("DEBUG", "INFO", "WARNING", "ERROR").
        log_file:     Chemin du fichier de log rotatif. None = console uniquement.
        max_bytes:    Taille max d'un fichier avant rotation.
        backup_count: Nombre de fichiers de backup conservés.
        fmt:          "json" pour la production, "text" pour le développement.
    """
    numeric_level = getattr(logging, level.upper(), logging.INFO)

    # --- Handlers ------------------------------------------------------------
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]

    if log_file:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.handlers.RotatingFileHandler(
            filename=log_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        handlers.append(file_handler)

    # --- Logging standard (capte aussi les libs tierces) ---------------------
    logging.basicConfig(
        format="%(message)s",
        level=numeric_level,
        handlers=handlers,
    )
    # Réduire le bruit des bibliothèques tierces
    for noisy in ("websockets", "httpx", "httpcore", "asyncio"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    # --- Shared processors (toujours appliqués) ------------------------------
    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
    ]

    if fmt == "json":
        # Production : JSON compact sur une ligne
        renderer: Any = structlog.processors.JSONRenderer()
    else:
        # Développement : sortie colorée lisible
        renderer = structlog.dev.ConsoleRenderer(colors=True)

    structlog.configure(
        processors=shared_processors
        + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    for handler in handlers:
        handler.setFormatter(formatter)


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """
    Retourne un logger structuré lié au module appelant.

    Args:
        name: Typiquement __name__ du module.

    Returns:
        Instance de BoundLogger prête à l'emploi.
    """
    return structlog.get_logger(name)
