"""Вспомогательные объекты для офлайн-тестов (без сети)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

from geolfond.query import COLUMNS, EXTENDED_COLUMNS

TITLES: tuple[str, ...] = tuple(column.title for column in COLUMNS)
EXTENDED_TITLES: tuple[str, ...] = tuple(column.title for column in EXTENDED_COLUMNS)

DEFAULT_ROW: dict[str, str] = {
    "Дата регистрации лицензии": "2024-03-15",
    "Уровень полномочий": "Роснедра",
    "Лицензия": "КРР022422НП",
    "Ссылка в АСЛН": (
        "https://asln.rfgf.ru/?asln&auth=aesia&elid=9&id_lc=159700&code_lc_cat_type=3"
    ),
    "Статус лицензии": "Действует",
    "Разделы реестра лицензий": "УВС",
    "Подгруппа полезных ископаемых": "Углеводородное сырье",
    "Тип реестра": "УВС",
}

#: Значения дополнительных колонок (как их отдаёт API для действующей лицензии).
DEFAULT_EXTENDED_ROW: dict[str, str | None] = {
    "ПИ": "нефть, газ природный горючий",
    "Субъект РФ": "Ханты-Мансийский автономный округ - Югра",
    "Наименование участка недр, предоставленного в пользование по лицензии,"
    " кадастровый номер месторождения или проявления полезных ископаемых в ГКМ": "Тестовый",
    "Пользователь недр, ИНН и ОГРН": 'ООО "ТЕСТ". ИНН: 1234567890. ОГРН: 1234567890123',
    "Координаты": "Тестовый\r\nТип пространственного объекта - Полигон",
    "Сведения о переоформлении лицензии на пользование недрами": None,
    "Предыдущие лицензии АСЛН": None,
    "Реквизиты документа, на основании которого выдана лицензия на пользование недрами": (
        "Приказ № 1 от 01.01.2024"
    ),
    "Уполномоченный орган власти": "Приволжскнедра",
    "Категория участка недр": (
        "Участок недр, не относящийся к участкам недр федерального значения"
    ),
    "Целевое назначение работ": "добыча",
    "Наличие полного электронного образа": "Есть",
    "Ссылка на карточку лицензии": (
        "https://bi.rfgf.ru/viewer?dashboardGuid=424bcc30107544679198cb9c46648085"
        "&sheetGuid=921447e0e75147fab766fb1587be1310&fit=true&ID=159700"
    ),
    "Сведения о внесении изменений и дополнений в лицензию на пользование недрами,"
    " сведения о наличии их электронных образов": None,
    "Сведения о прекращении, приостановлении и ограничении права пользования недрами": None,
    "Дата аннулирования лицензии": None,
    "Дата окончания действия лицензии": "2027-09-14",
    "Срок и условия приостановления или ограничения права пользования недрами": None,
}


def make_body(
    rows: Sequence[dict[str, Any]],
    *,
    record_count: int | None = None,
    cols: Sequence[str] = TITLES,
) -> dict[str, Any]:
    """Собрать ответ API в формате ``result.data.cols`` + ``result.data.values``."""
    values = [[row.get(title) for row in rows] for title in cols]
    return {
        "hasError": False,
        "result": {
            "recordCount": len(rows) if record_count is None else record_count,
            "data": {"cols": [[title] for title in cols], "values": values},
        },
    }


def make_extended_body(rows: Sequence[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Ответ API с полным набором колонок: базовые + дополнительные."""
    if rows is None:
        rows = [{**DEFAULT_ROW, **DEFAULT_EXTENDED_ROW}]
    return make_body(rows, cols=TITLES + EXTENDED_TITLES)


class FakeResponse:
    """Минимальный аналог ``requests.Response``."""

    def __init__(self, status_code: int = 200, body: Any = None) -> None:
        self.status_code = status_code
        self._body = body
        self.text = "" if body is None else json.dumps(body, ensure_ascii=False)

    def json(self) -> Any:
        if self._body is None:
            raise ValueError("Expecting value: line 1 column 1 (char 0)")
        return self._body


class FakeSession:
    """Подмена ``requests.Session``: отдаёт заранее заданные ответы и пишет вызовы."""

    def __init__(self, *responses: FakeResponse | Exception) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.verify: bool | str = True
        self.proxies: dict[str, str] = {}
        self.headers: dict[str, str] = {}
        self.closed = False

    def post(self, url: str, *, json: dict[str, Any], timeout: float) -> FakeResponse:
        self.calls.append({"url": url, "json": json, "timeout": timeout})
        if not self._responses:
            raise AssertionError("клиент сделал лишний запрос")
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self) -> None:
        self.closed = True
