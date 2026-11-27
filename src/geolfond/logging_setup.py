"""Настройка логирования приложения."""

from __future__ import annotations

import logging

LOG_FORMAT = "%(asctime)s %(levelname)-7s %(message)s"
DATE_FORMAT = "%H:%M:%S"


def setup_logging(debug: bool = False) -> None:
    """Настроить корневой логгер (с перезаписью ранее настроенных обработчиков)."""
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        format=LOG_FORMAT,
        datefmt=DATE_FORMAT,
        force=True,
    )
    for noisy in ("curl_cffi",):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if debug:
        logging.getLogger(__name__).debug("Включён подробный вывод")
