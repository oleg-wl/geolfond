"""Загрузка и создание файла конфигурации ``config.toml``."""

from __future__ import annotations

import logging
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from .errors import ConfigError
from .save import SUPPORTED_FORMATS

log = logging.getLogger(__name__)

DEFAULT_CONFIG_PATH: Final = Path("config.toml")
DEFAULT_OUTPUT_DIR: Final = Path("data")
DEFAULT_CACHE_DIR: Final = Path("data/cache")
DEFAULT_FORMATS: Final[tuple[str, ...]] = ("xlsx",)
DEFAULT_IMPERSONATE: Final = "chrome"
ALLOWED_KEYS: Final[frozenset[str]] = frozenset(
    {
        "output_dir",
        "cache_dir",
        "formats",
        "timeout",
        "retries",
        "verify_ssl",
        "proxy",
        "impersonate",
    }
)

TEMPLATE: Final = """\
# Конфигурация geolfond.
# Файл создаётся командой `geolfond init`; значения по умолчанию подходят
# для большинства запусков.

# Каталог для сохранения выгрузок (создаётся автоматически).
output_dir = "data"

# Каталог кеша сырых ответов API. Скачанные страницы (gzip-JSON) лежат здесь,
# поэтому повторная сборка истории идёт без обращений к серверу.
cache_dir = "data/cache"

# Форматы сохранения: "xlsx", "csv", "json". Можно указать несколько.
formats = ["xlsx"]

# Таймаут одного HTTP-запроса к bi.rfgf.ru, секунды.
timeout = 120.0

# Сколько раз повторять запрос при сетевой ошибке или ответе 502/503/504.
retries = 3

# Проверять TLS-сертификат bi.rfgf.ru.
# Отключай только при проблемах с корпоративным прокси.
verify_ssl = true

# Прокси для запросов: "http://proxy.company.local:3128",
# "socks5h://127.0.0.1:1080" (SOCKS поддерживается curl, доп. пакеты не нужны).
# proxy = "http://proxy.company.local:3128"

# Маскировка под браузер: curl_cffi подставляет TLS/HTTP2-отпечаток и заголовки
# выбранного браузера ("chrome", "chrome131", "firefox", "safari", "edge").
# Пустая строка отключает маскировку — тогда запросы идут с обычным отпечатком.
impersonate = "chrome"
"""


@dataclass(frozen=True, slots=True)
class Settings:
    """Настройки запуска."""

    output_dir: Path = DEFAULT_OUTPUT_DIR
    cache_dir: Path = DEFAULT_CACHE_DIR
    formats: tuple[str, ...] = DEFAULT_FORMATS
    timeout: float = 120.0
    retries: int = 3
    verify_ssl: bool = True
    proxy: str | None = None
    impersonate: str | None = DEFAULT_IMPERSONATE



def write_default_config(path: Path = DEFAULT_CONFIG_PATH, *, force: bool = False) -> Path:
    """Создать конфиг из шаблона. Существующий файл не трогаем без ``force``."""
    if path.exists() and not force:
        return path
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(TEMPLATE, encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"не удалось записать {path}: {exc}") from exc
    return path


def _as_path(raw: dict[str, Any], path: Path, key: str, default: Path) -> Path:
    """Каталог из конфига; отсутствующий ключ — значение по умолчанию."""
    value = raw.get(key)
    if value is None:
        return default
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{path}: {key} должен быть непустой строкой")
    return Path(value).expanduser()


def _as_formats(raw: dict[str, Any], path: Path) -> tuple[str, ...]:
    value = raw.get("formats", list(DEFAULT_FORMATS))
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list) or not value:
        raise ConfigError(f"{path}: formats должен быть непустым списком строк")
    unknown = sorted(set(value) - set(SUPPORTED_FORMATS))
    if unknown:
        raise ConfigError(
            f"{path}: неизвестные форматы {', '.join(map(str, unknown))}; "
            f"допустимо: {', '.join(SUPPORTED_FORMATS)}"
        )
    return tuple(str(item) for item in value)


def _as_number(raw: dict[str, Any], path: Path, key: str, default: float, *, minimum: float):
    value = raw.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConfigError(f"{path}: {key} должен быть числом")
    if value < minimum:
        raise ConfigError(f"{path}: {key} должен быть >= {minimum}")
    return float(value) if isinstance(default, float) else int(value)


def _as_bool(raw: dict[str, Any], path: Path, key: str, default: bool) -> bool:
    value = raw.get(key, default)
    if not isinstance(value, bool):
        raise ConfigError(f"{path}: {key} должен быть true или false")
    return value


def _as_impersonate(raw: dict[str, Any], path: Path) -> str | None:
    """Профиль браузера для curl_cffi; пустая строка и ``"none"`` — без маскировки."""
    value = raw.get("impersonate", DEFAULT_IMPERSONATE)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ConfigError(f'{path}: impersonate должен быть строкой, например "chrome"')
    name = value.strip().lower()
    return None if name in {"", "none", "off"} else name


def load_settings(path: Path = DEFAULT_CONFIG_PATH) -> Settings:
    """Прочитать конфиг. Отсутствующий файл — не ошибка: берём умолчания."""
    if not path.exists():
        log.debug("%s не найден, используются значения по умолчанию", path)
        return Settings()
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{path}: некорректный TOML — {exc}") from exc
    except OSError as exc:
        raise ConfigError(f"{path}: не удалось прочитать — {exc}") from exc

    unknown = sorted(set(raw) - ALLOWED_KEYS)
    if unknown:
        raise ConfigError(f"{path}: неизвестные параметры: {', '.join(unknown)}")

    proxy = raw.get("proxy")
    if proxy is not None and (not isinstance(proxy, str) or not proxy.strip()):
        raise ConfigError(f"{path}: proxy должен быть непустой строкой")

    return Settings(
        output_dir=_as_path(raw, path, "output_dir", DEFAULT_OUTPUT_DIR),
        cache_dir=_as_path(raw, path, "cache_dir", DEFAULT_CACHE_DIR),
        formats=_as_formats(raw, path),
        timeout=_as_number(raw, path, "timeout", 120.0, minimum=1),
        retries=_as_number(raw, path, "retries", 3, minimum=1),
        verify_ssl=_as_bool(raw, path, "verify_ssl", True),
        proxy=proxy,
        impersonate=_as_impersonate(raw, path),
    )

