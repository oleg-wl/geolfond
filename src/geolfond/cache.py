"""Кеш сырых ответов API на диске.

Полная история лицензирования — 12 страниц по 25 000 строк и около 25 минут
работы. Кеш позволяет скачать сырые страницы один раз, а потом собирать книгу
Excel из них: обработку можно менять и перезапускать без обращений к API.

Раскладка — каталог на запрос (фильтры + набор колонок + размер страницы):

    data/cache/asln-all-extended-1f3a2b4c5d/manifest.json
    data/cache/asln-all-extended-1f3a2b4c5d/page_000000000.json.gz

``manifest.json`` хранит описание запроса, общее число строк и список уже
скачанных страниц; страница — ответ сервера как есть (``cols``/``values``/
``recordCount``), сжатый gzip. Имя файла — смещение страницы от начала выборки,
поэтому прерванная выгрузка продолжается с того места, где остановилась.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

from .api import RawTable
from .errors import CacheError
from .query import Filters

log = logging.getLogger(__name__)

#: Версия формата кеша: при несовпадении каталог перечитывается с нуля.
CACHE_VERSION: Final = 1

MANIFEST_NAME: Final = "manifest.json"


def _now() -> str:
    """Отметка времени в локальном часовом поясе (ISO 8601, до секунд)."""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def request_for(
    filters: Filters | None = None,
    *,
    extended: bool = False,
    sort_column: int | None = None,
    page_size: int | None = None,
) -> dict[str, Any]:
    """Описание запроса, под которое строится кеш.

    Достаточно, чтобы отличить наборы данных друг от друга: фильтры, набор
    колонок, колонка сортировки и размер страницы (от него зависит разбиение
    на файлы).
    """
    actual = Filters() if filters is None else filters
    return {
        "filters": {name: list(values) for name, values in actual.items()},
        "extended": extended,
        "sort_column": sort_column,
        "page_size": page_size,
    }


def _digest(request: dict[str, Any]) -> str:
    text = json.dumps(request, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:10]


def _slug(request: dict[str, Any]) -> str:
    """Имя каталога кеша: читаемое начало плюс короткий хеш запроса."""
    kind = "all" if not request["filters"] else "filtered"
    columns = "extended" if request["extended"] else "basic"
    return f"asln-{kind}-{columns}-{_digest(request)}"


def describe_request(request: dict[str, Any]) -> str:
    """Короткое описание запроса для консоли."""
    filters = request.get("filters") or {}
    parts = [f"{name}: {', '.join(values)}" for name, values in filters.items()]
    columns = "extended" if request.get("extended") else "basic"
    text = "; ".join(parts) if parts else "без фильтров"
    return f"{text} ({columns})"


def _page_name(offset: int) -> str:
    return f"page_{offset:09d}.json.gz"


def _empty_manifest(request: dict[str, Any]) -> dict[str, Any]:
    stamp = _now()
    return {
        "version": CACHE_VERSION,
        "key": _slug(request),
        "request": request,
        "created_at": stamp,
        "updated_at": stamp,
        "total": None,
        "pages": {},
    }


def _read_manifest(path: Path) -> dict[str, Any] | None:
    """Прочитать ``manifest.json``; ``None`` — файла нет или он не читается."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        log.warning("Кеш %s повреждён (%s) — набор будет скачан заново", path.parent, exc)
        return None
    if not isinstance(data, dict) or data.get("version") != CACHE_VERSION:
        log.warning("Кеш %s другой версии — набор будет скачан заново", path.parent)
        return None
    if not isinstance(data.get("pages"), dict) or not isinstance(data.get("request"), dict):
        log.warning("Кеш %s без описания запроса — набор будет скачан заново", path.parent)
        return None
    return data


def _table_body(table: RawTable) -> dict[str, Any]:
    """Ответ API в том же виде, в каком его отдаёт сервер (без ``result``)."""
    return {
        "cols": list(table.cols),
        "values": [list(column) for column in table.values],
        "record_count": table.record_count,
    }


def _table_from_body(body: Any) -> RawTable:
    """Разобрать страницу из кеша и проверить её целостность."""
    if not isinstance(body, dict):
        raise ValueError("страница кеша — не объект JSON")
    cols = tuple(str(name) for name in body["cols"])
    values = tuple(tuple(column) for column in body["values"])
    record_count = int(body["record_count"])
    if not cols:
        raise ValueError("в странице кеша нет колонок")
    if len(cols) != len(values):
        raise ValueError(f"колонок {len(cols)}, а массивов значений {len(values)}")
    widths = {len(column) for column in values}
    if len(widths) > 1:
        raise ValueError(f"колонки страницы кеша разной длины: {sorted(widths)}")
    return RawTable(cols, values, record_count)


def _write_atomic(path: Path, payload: bytes) -> None:
    """Записать файл целиком: сначала во временный, потом переименовать."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(payload)
        os.replace(temp_name, path)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


def _write_page(path: Path, table: RawTable) -> None:
    body = json.dumps(_table_body(table), ensure_ascii=False, separators=(",", ":"))
    _write_atomic(path, gzip.compress(body.encode("utf-8"), compresslevel=6))


def _read_page(path: Path) -> RawTable:
    with gzip.open(path, "rb") as stream:
        body = json.loads(stream.read().decode("utf-8"))
    return _table_from_body(body)


def _directory_size(path: Path) -> int:
    total = 0
    for item in path.rglob("*"):
        if item.is_file():
            try:
                total += item.stat().st_size
            except OSError:  # файл успели удалить — размер не важен
                continue
    return total


@dataclass(frozen=True, slots=True)
class DatasetInfo:
    """Что лежит в одном наборе кеша — для ``geolfond cache``."""

    path: Path
    request: dict[str, Any]
    total: int | None
    rows: int
    pages: int
    bytes: int
    created_at: str | None
    updated_at: str | None


def _info(path: Path, manifest: dict[str, Any]) -> DatasetInfo:
    pages = manifest["pages"]
    rows = sum(int(entry.get("rows") or 0) for entry in pages.values() if isinstance(entry, dict))
    total = manifest.get("total")
    return DatasetInfo(
        path=path,
        request=manifest["request"],
        total=total if isinstance(total, int) else None,
        rows=rows,
        pages=len(pages),
        bytes=_directory_size(path),
        created_at=manifest.get("created_at"),
        updated_at=manifest.get("updated_at"),
    )


def list_datasets(root: Path) -> list[DatasetInfo]:
    """Наборы кеша в каталоге ``root``, свежие — первыми."""
    if not root.is_dir():
        return []
    try:
        items = sorted(root.iterdir())
    except OSError as exc:
        raise CacheError(f"не удалось прочитать каталог кеша {root}: {exc}") from exc
    infos: list[DatasetInfo] = []
    for item in items:
        if not item.is_dir():
            continue
        manifest = _read_manifest(item / MANIFEST_NAME)
        if manifest is not None:
            infos.append(_info(item, manifest))
    return sorted(infos, key=lambda info: info.updated_at or "", reverse=True)


def clear_datasets(root: Path, *, name: str | None = None) -> list[Path]:
    """Удалить наборы кеша: все или только ``name``. Возвращает удалённые каталоги."""
    if not root.is_dir():
        return []
    if name is None:
        targets = [item for item in sorted(root.iterdir()) if item.is_dir()]
    else:
        target = root / name
        if not target.is_dir():
            raise CacheError(f"в кеше {root} нет набора {name}")
        targets = [target]
    removed: list[Path] = []
    for target in targets:
        try:
            shutil.rmtree(target)
        except OSError as exc:
            raise CacheError(f"не удалось удалить кеш {target}: {exc}") from exc
        log.info("Удалён кеш: %s", target)
        removed.append(target)
    return removed


class RawCache:
    """Каталог с сырыми страницами одного запроса к API.

    Кеш — ускоритель, поэтому ошибки записи не прерывают выгрузку: они только
    пишутся в лог (исключение — явная очистка, см. :func:`clear_datasets`).
    """

    def __init__(self, root: Path, request: dict[str, Any]) -> None:
        self._request = request
        self.key = _slug(request)
        self.path = root / self.key
        self._manifest: dict[str, Any] | None = None

    @classmethod
    def for_request(
        cls,
        root: Path,
        *,
        filters: Filters | None = None,
        extended: bool = False,
        sort_column: int | None = None,
        page_size: int | None = None,
    ) -> RawCache:
        """Кеш под конкретный запрос: фильтры, колонки, сортировка, размер страницы."""
        request = request_for(
            filters, extended=extended, sort_column=sort_column, page_size=page_size
        )
        return cls(root, request)

    @property
    def request(self) -> dict[str, Any]:
        return self._request

    def _load(self) -> dict[str, Any]:
        if self._manifest is None:
            manifest = _read_manifest(self.path / MANIFEST_NAME)
            if manifest is None:
                manifest = _empty_manifest(self._request)
            elif manifest["request"] != self._request:
                log.warning(
                    "Кеш %s собран для другого запроса — набор будет скачан заново", self.path
                )
                manifest = _empty_manifest(self._request)
            self._manifest = manifest
        return self._manifest

    def _save(self, manifest: dict[str, Any]) -> None:
        payload = json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True)
        try:
            _write_atomic(self.path / MANIFEST_NAME, payload.encode("utf-8"))
        except OSError as exc:
            log.warning("Не удалось записать %s: %s", self.path / MANIFEST_NAME, exc)
            return
        self._manifest = manifest

    @property
    def total(self) -> int | None:
        """Общее число строк в выборке — по последнему запуску."""
        total = self._load().get("total")
        return total if isinstance(total, int) else None

    @property
    def rows(self) -> int:
        """Сколько строк уже лежит в кеше."""
        return _info(self.path, self._load()).rows

    @property
    def pages(self) -> list[int]:
        """Смещения скачанных страниц по возрастанию."""
        return sorted(int(offset) for offset in self._load()["pages"])

    def get(self, offset: int) -> RawTable | None:
        """Страница из кеша; ``None`` — её нет или файл не читается."""
        entry = self._load()["pages"].get(str(offset))
        if not isinstance(entry, dict):
            return None
        path = self.path / str(entry.get("file") or "")
        try:
            table = _read_page(path)
        except (OSError, EOFError, ValueError, KeyError, TypeError) as exc:
            log.warning("Страница кеша %s не читается (%s) — будет скачана заново", path, exc)
            return None
        log.debug("Из кеша: offset=%d, строк=%d", offset, table.row_count)
        return table

    def put(self, offset: int, table: RawTable) -> Path | None:
        """Сохранить страницу и отметить её в манифесте; ``None`` — не удалось."""
        name = _page_name(offset)
        try:
            _write_page(self.path / name, table)
        except OSError as exc:
            log.warning("Не удалось записать страницу кеша %s: %s", self.path, exc)
            return None
        manifest = dict(self._load())
        pages = dict(manifest["pages"])
        pages[str(offset)] = {
            "rows": table.row_count,
            "record_count": table.record_count,
            "file": name,
            "fetched_at": _now(),
        }
        manifest["pages"] = pages
        manifest["updated_at"] = _now()
        self._save(manifest)
        return self.path / name

    def set_total(self, total: int) -> None:
        """Запомнить общее число строк — нужно для докачки и офлайн-режима."""
        manifest = dict(self._load())
        if manifest.get("total") == total:
            return
        manifest["total"] = total
        manifest["updated_at"] = _now()
        self._save(manifest)
