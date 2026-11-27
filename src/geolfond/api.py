"""HTTP-клиент публичного BI API Роснедр.

Схема работы повторяет прежний ``Parser/client/reestr.py``: сначала запрос
с ``limit=1``, чтобы узнать ``recordCount``, затем один запрос со всеми строками.

Запросы идут через ``curl_cffi``: он подставляет TLS/HTTP2-отпечаток и заголовки
настоящего браузера (``impersonate``), поэтому выгрузка не выделяется среди
обычных посетителей дашборда.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from curl_cffi import requests as curl_requests
from curl_cffi.requests import RequestsError
from curl_cffi.requests.exceptions import ImpersonateError

from .errors import ApiError
from .query import (
    API_URL,
    DASHBOARD_GUID,
    HEADERS,
    LICENSE_SORT_COLUMN,
    NO_IMPERSONATE_HEADERS,
    Filters,
    build_payload,
    dashboard_payload,
    viewer_url,
)

if TYPE_CHECKING:
    from .cache import RawCache

log = logging.getLogger(__name__)

#: Коды ответа, при которых имеет смысл повторить запрос.
RETRY_STATUSES: Final[frozenset[int]] = frozenset({502, 503, 504})

#: Профиль браузера по умолчанию (см. ``curl_cffi``: chrome, firefox, safari, edge).
DEFAULT_IMPERSONATE: Final = "chrome"

#: Размер страницы при постраничной загрузке: один запрос ≈100 МБ JSON
#: для полной выборки с дополнительными колонками.
DEFAULT_PAGE_SIZE: Final = 25_000


def make_session(impersonate: str | None = DEFAULT_IMPERSONATE) -> curl_requests.Session:
    """Создать сессию ``curl_cffi``.

    При ``impersonate`` (например, ``"chrome"`` или ``"chrome131"``) curl подставляет
    отпечаток TLS/HTTP2 и заголовки выбранного браузера. ``None`` или пустая строка
    отключают маскировку — тогда остаются только обычные заголовки.
    """
    if impersonate:
        log.debug("Маскировка под браузер: %s", impersonate)
        return curl_requests.Session(impersonate=impersonate)
    log.info('Маскировка под браузер отключена (impersonate = "")')
    return curl_requests.Session()


@dataclass(frozen=True, slots=True)
class RawTable:
    """Таблица в том виде, в каком её отдаёт API.

    ``values`` — колонко-ориентированный список: ``values[i]`` содержит все
    значения i-й колонки (так же, как ``result.data.values`` в ответе).
    """

    cols: tuple[str, ...]
    values: tuple[tuple[Any, ...], ...]
    record_count: int

    @property
    def row_count(self) -> int:
        return len(self.values[0]) if self.values else 0

    def rows(self) -> Iterator[tuple[Any, ...]]:
        return zip(*self.values, strict=True)


def parse_table(body: dict[str, Any]) -> RawTable:
    """Разобрать ``result.data.cols`` и ``result.data.values`` из ответа API."""
    try:
        result = body["result"]
        data = result["data"]
        cols = tuple(column[0] for column in data["cols"])
        values = tuple(tuple(column) for column in data["values"])
        record_count = int(result["recordCount"])
    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise ApiError(f"неожиданная структура ответа API: {exc!r}") from exc

    if not cols:
        raise ApiError("в ответе API нет колонок")
    if len(cols) != len(values):
        raise ApiError(f"в ответе {len(cols)} колонок, но {len(values)} массивов значений")
    widths = {len(column) for column in values}
    if len(widths) > 1:
        raise ApiError(f"колонки ответа разной длины: {sorted(widths)}")
    return RawTable(cols, values, record_count)


def _error_message(body: dict[str, Any]) -> str:
    error_type = body.get("errorType")
    message = body.get("errorMessage") or "сервер вернул hasError без описания"
    return f"{error_type}: {message}" if error_type else str(message)


class AslnClient:
    """Клиент ``https://bi.rfgf.ru/corelogic/api/query``."""

    def __init__(
        self,
        *,
        timeout: float = 120.0,
        retries: int = 3,
        backoff: float = 1.5,
        verify: bool = True,
        proxy: str | None = None,
        impersonate: str | None = DEFAULT_IMPERSONATE,
        dashboard_guid: str = DASHBOARD_GUID,
        session: Any | None = None,
    ) -> None:
        if retries < 1:
            raise ValueError("retries должен быть >= 1")
        if timeout <= 0:
            raise ValueError("timeout должен быть > 0")

        self._timeout = timeout
        self._retries = retries
        self._backoff = backoff
        self._impersonate = impersonate
        self._owns_session = session is None
        self._session = make_session(impersonate) if session is None else session

        self._session.verify = verify
        headers = dict(HEADERS)
        if not impersonate:
            headers.update(NO_IMPERSONATE_HEADERS)
        headers["referer"] = viewer_url(dashboard_guid)
        for name, value in headers.items():
            self._session.headers.setdefault(name, value)
        if proxy:
            self._session.proxies = {"http": proxy, "https": proxy}
        if not verify:
            log.warning("Проверка TLS-сертификата отключена (verify_ssl = false)")

    def __enter__(self) -> AslnClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_session:
            self._session.close()

    def query(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Отправить payload и вернуть разобранное тело ответа.

        Повторяет запрос при сетевых ошибках и ответах 502/503/504.
        Ошибки уровня API (``hasError``, HTTP != 200, не-JSON) — сразу исключение.
        """
        last_error: Exception | None = None
        if log.isEnabledFor(logging.DEBUG):
            log.debug("POST %s\n%s", API_URL, json.dumps(payload, ensure_ascii=False, indent=2))
        for attempt in range(1, self._retries + 1):
            try:
                response = self._session.post(API_URL, json=payload, timeout=self._timeout)
            except ImpersonateError as exc:
                raise ApiError(
                    f"профиль браузера {self._impersonate!r} не поддерживается: {exc}"
                ) from exc
            except RequestsError as exc:
                last_error = exc
                log.warning("Сетевая ошибка (попытка %d из %d): %s", attempt, self._retries, exc)
            else:
                if response.status_code in RETRY_STATUSES:
                    last_error = ApiError(
                        f"HTTP {response.status_code}", status=response.status_code
                    )
                    log.warning(
                        "Сервер вернул HTTP %d (попытка %d из %d)",
                        response.status_code,
                        attempt,
                        self._retries,
                    )
                else:
                    return self._parse(response)
            if attempt < self._retries:
                time.sleep(self._backoff**attempt)

        raise ApiError(
            f"запрос к {API_URL} не удался за {self._retries} попытки: {last_error}"
        ) from last_error

    @staticmethod
    def _parse(response: curl_requests.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError as exc:
            raise ApiError(f"ответ не является JSON (HTTP {response.status_code})") from exc
        if not isinstance(body, dict):
            raise ApiError(f"неожиданный ответ API (HTTP {response.status_code})")
        if response.status_code != 200:
            raise ApiError(_error_message(body), status=response.status_code)
        if body.get("hasError"):
            raise ApiError(_error_message(body), status=response.status_code)
        return body

    def count(self, filters: Filters | None = None, *, extended: bool = False) -> int:
        """Сколько всего строк подходит под фильтр (запрос с ``limit=1``)."""
        body = self.query(build_payload(limit=1, filters=filters, extended=extended))
        try:
            return int(body["result"]["recordCount"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ApiError(f"в ответе нет result.recordCount: {exc!r}") from exc

    def fetch(
        self,
        *,
        limit: int,
        offset: int = 0,
        filters: Filters | None = None,
        extended: bool = False,
        sort_column: int | None = None,
    ) -> RawTable:
        """Запросить не более ``limit`` строк, начиная с ``offset``."""
        payload = build_payload(
            limit=limit,
            offset=offset,
            filters=filters,
            extended=extended,
            sort_column=sort_column,
        )
        return parse_table(self.query(payload))

    def fetch_dashboard(self, dashboard_guid: str = DASHBOARD_GUID) -> dict[str, Any]:
        """Структура дашборда: листы, виджеты и настоящие guid-ы колонок.

        Это тот же запрос, который выполняет сам дашборд при открытии, поэтому
        им можно проверить ``DASHBOARD_GUID``/``WIDGET_GUID``/guid-ы колонок
        без DevTools.
        """
        body = self.query(dashboard_payload(dashboard_guid))
        result = body.get("result")
        if not isinstance(result, dict):
            raise ApiError("в ответе нет result структуры дашборда")
        return result

    def fetch_all(
        self,
        filters: Filters | None = None,
        *,
        extended: bool = False,
        cache: RawCache | None = None,
        refresh: bool = False,
        offline: bool = False,
    ) -> RawTable:
        """Два запроса: узнать ``recordCount`` и забрать все строки.

        С ``cache`` уже скачанная выборка берётся с диска (``refresh`` —
        перекачать), а ``offline`` запрещает любые запросы к серверу.
        """
        if offline and cache is None:
            raise ValueError("offline требует кеш: неоткуда брать строки")
        if offline:
            cached = cache.get(0)
            if cached is None:
                raise ApiError(f"в кеше {cache.path} нет выборки: запустите без --offline")
            log.info("Из кеша: %s (%d строк)", cache.path, cached.row_count)
            return cached
        if cache is not None and not refresh:
            cached = cache.get(0)
            total = cache.total
            if cached is not None and total is not None and cached.row_count == total:
                log.info("Из кеша: %s (%d строк)", cache.path, cached.row_count)
                return cached

        total = self.count(filters, extended=extended)
        log.info("Сервер сообщил о %d записях", total)
        if cache is not None:
            cache.set_total(total)
        table = self.fetch(limit=max(total, 1), filters=filters, extended=extended)
        if table.row_count != total:
            raise ApiError(
                f"получено {table.row_count} строк из {total}: "
                "сервер ограничивает размер одного ответа"
            )
        if cache is not None:
            cache.put(0, table)
        return table

    def iter_pages(
        self,
        filters: Filters | None = None,
        *,
        extended: bool = False,
        page_size: int = DEFAULT_PAGE_SIZE,
        cache: RawCache | None = None,
        refresh: bool = False,
        offline: bool = False,
    ) -> Iterator[RawTable]:
        """Постранично забрать всю выборку — для объёмов больше одного ответа.

        Страницы идут по возрастанию номера лицензии
        (:data:`geolfond.query.LICENSE_SORT_COLUMN`): при сортировке по
        неуникальной колонке сервер возвращает перекрывающиеся страницы.
        Каждая страница отдаётся сразу, поэтому вызывающий код может обработать
        её и освободить память до запроса следующей.

        С ``cache`` скачанные страницы сохраняются на диск и при следующем
        запуске берутся оттуда: прерванная выгрузка продолжается с того места,
        где остановилась, а ``offline`` вообще не обращается к серверу.
        """
        if page_size < 1:
            raise ValueError("page_size должен быть >= 1")
        if offline and cache is None:
            raise ValueError("offline требует кеш: неоткуда брать страницы")

        if offline:
            total = cache.total
            if total is None:
                raise ApiError(
                    f"в кеше {cache.path} нет общего числа строк: запустите без --offline"
                )
            log.info("Офлайн-режим: %d строк из кеша %s", total, cache.path)
        else:
            total = self.count(filters, extended=extended)
            log.info("Сервер сообщил о %d записях", total)
            if cache is not None:
                cache.set_total(total)

        offset = 0
        while offset < total:
            limit = min(page_size, total - offset)
            table: RawTable | None = None
            if cache is not None and not refresh:
                table = cache.get(offset)
                if table is not None and table.row_count != limit:
                    log.info(
                        "В кеше %d строк вместо %d (offset=%d) — страница будет скачана заново",
                        table.row_count,
                        limit,
                        offset,
                    )
                    table = None
            if table is None:
                if offline:
                    raise ApiError(
                        f"в кеше {cache.path} нет страницы offset={offset} "
                        f"(строк {limit}): запустите без --offline"
                    )
                table = self.fetch(
                    limit=limit,
                    offset=offset,
                    filters=filters,
                    extended=extended,
                    sort_column=LICENSE_SORT_COLUMN,
                )
                if cache is not None:
                    cache.put(offset, table)
            if table.row_count == 0:
                raise ApiError(f"сервер вернул пустую страницу на offset={offset} из {total}")
            log.debug("Страница: offset=%d, строк=%d", offset, table.row_count)
            yield table
            offset += table.row_count
