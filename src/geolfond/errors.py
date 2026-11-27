"""Исключения приложения.

Все ошибки, которые должны быть показаны пользователю без трассировки,
наследуются от :class:`GeolfondError`.
"""

from __future__ import annotations


class GeolfondError(Exception):
    """Базовая ошибка приложения."""


class ConfigError(GeolfondError):
    """Ошибка в файле конфигурации."""


class ApiError(GeolfondError):
    """Ошибка обмена с BI API Роснедр."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class DataError(GeolfondError):
    """Неожиданная структура или содержимое полученных данных."""


class SaveError(GeolfondError):
    """Не удалось сохранить результат."""


class CacheError(GeolfondError):
    """Не удалось удалить или прочитать кеш сырых ответов."""
