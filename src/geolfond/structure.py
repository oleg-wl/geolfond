"""Разбор структуры дашборда, полученной запросом ``GetDashboardAggregateRoot+Query``.

Ответ дашборда содержит листы, виджеты и колонки с *настоящими* ``guid`` — это
единственный публичный способ проверить константы ``DASHBOARD_GUID``,
``WIDGET_GUID`` и guid-ы колонок в :mod:`geolfond.query`, не открывая DevTools.

Ответ большой и вложенный, поэтому модуль сводит его к плоским dataclass-ам
(:class:`Dashboard`, :class:`Sheet`, :class:`Widget`, :class:`WidgetColumn`),
а :func:`check_dashboard` сверяет их с константами запроса.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .errors import DataError
from .query import COLUMNS, DIMENSION_ID, MEASURE_GROUP_ID, SHEET_GUID, WIDGET_GUID, Column


@dataclass(frozen=True, slots=True)
class WidgetColumn:
    """Колонка виджета: то, что попадает в payload запроса данных."""

    attribute: str
    guid: str
    dimension: str | None


@dataclass(frozen=True, slots=True)
class Widget:
    """Виджет дашборда; колонки есть только у виджетов с raw-OLAP настройками."""

    guid: str
    type: str
    measure_group: str | None
    columns: tuple[WidgetColumn, ...]


@dataclass(frozen=True, slots=True)
class Sheet:
    """Лист дашборда."""

    guid: str
    name: str
    widgets: tuple[Widget, ...]


@dataclass(frozen=True, slots=True)
class Dashboard:
    """Разобранная структура дашборда."""

    guid: str
    name: str
    last_modified: str | None
    sheets: tuple[Sheet, ...]

    def find_widget(self, guid: str) -> tuple[Sheet, Widget] | None:
        """Найти виджет по guid вместе с листом, на котором он лежит."""
        for sheet in self.sheets:
            for widget in sheet.widgets:
                if widget.guid == guid:
                    return sheet, widget
        return None


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _columns(measure_group: Any) -> tuple[WidgetColumn, ...]:
    """Колонки из ``dataSettings.rawOlapSettings.measureGroup.columns``."""
    if not isinstance(measure_group, dict):
        return ()
    columns = measure_group.get("columns")
    if not isinstance(columns, list):
        return ()

    result: list[WidgetColumn] = []
    for column in columns:
        if not isinstance(column, dict):
            continue
        attribute = column.get("attributeId")
        guid = column.get("guid")
        if not isinstance(attribute, str) or not isinstance(guid, str):
            continue
        dimension_id = column.get("dimensionId")
        dimension = dimension_id.get("value") if isinstance(dimension_id, dict) else None
        result.append(
            WidgetColumn(
                attribute=attribute,
                guid=guid,
                dimension=dimension if isinstance(dimension, str) else None,
            )
        )
    return tuple(result)


def _widget(raw: dict[str, Any]) -> Widget:
    settings = raw.get("dataSettings")
    raw_olap = settings.get("rawOlapSettings") if isinstance(settings, dict) else None
    measure_group = raw_olap.get("measureGroup") if isinstance(raw_olap, dict) else None
    group_id = measure_group.get("id") if isinstance(measure_group, dict) else None
    return Widget(
        guid=_text(raw.get("guid")),
        type=_text(raw.get("type")),
        measure_group=group_id if isinstance(group_id, str) else None,
        columns=_columns(measure_group),
    )


def parse_dashboard(result: dict[str, Any]) -> Dashboard:
    """Привести ``result`` ответа ``GetDashboardAggregateRoot+Query`` к dataclass-ам."""
    if not isinstance(result, dict):
        raise DataError("структура дашборда должна быть объектом JSON")
    raw_sheets = result.get("sheets")
    if not isinstance(raw_sheets, list) or not raw_sheets:
        raise DataError("в структуре дашборда нет листов")

    sheets: list[Sheet] = []
    for raw_sheet in raw_sheets:
        if not isinstance(raw_sheet, dict):
            raise DataError("лист дашборда должен быть объектом JSON")
        raw_widgets = raw_sheet.get("widgets")
        widgets = tuple(
            _widget(raw_widget)
            for raw_widget in (raw_widgets if isinstance(raw_widgets, list) else ())
            if isinstance(raw_widget, dict)
        )
        sheets.append(
            Sheet(
                guid=_text(raw_sheet.get("guid")),
                name=_text(raw_sheet.get("name")),
                widgets=widgets,
            )
        )

    last_modified = result.get("lastModified")
    return Dashboard(
        guid=_text(result.get("guid")),
        name=_text(result.get("name")),
        last_modified=last_modified if isinstance(last_modified, str) else None,
        sheets=tuple(sheets),
    )


def check_dashboard(
    dashboard: Dashboard,
    *,
    widget_guid: str = WIDGET_GUID,
    sheet_guid: str = SHEET_GUID,
    columns: tuple[Column, ...] = COLUMNS,
) -> list[str]:
    """Сверить структуру дашборда с константами запроса.

    Возвращает список расхождений (пустой — всё совпало): лист, виджет, группа
    мер, наличие каждой колонки, её ``guid`` и измерение.
    """
    problems: list[str] = []
    if not any(sheet.guid == sheet_guid for sheet in dashboard.sheets):
        problems.append(f"на дашборде нет листа {sheet_guid}")

    found = dashboard.find_widget(widget_guid)
    if found is None:
        problems.append(f"на дашборде нет виджета {widget_guid}")
        return problems
    _, widget = found

    if widget.measure_group != MEASURE_GROUP_ID:
        problems.append(
            f"группа мер виджета {widget.measure_group!r}, ожидалась {MEASURE_GROUP_ID!r}"
        )

    real = {column.attribute: column for column in widget.columns}
    for column in columns:
        actual = real.get(column.attribute)
        if actual is None:
            problems.append(f"в виджете нет колонки {column.attribute}")
            continue
        if actual.guid != column.guid:
            problems.append(f"{column.attribute}: guid {actual.guid}, в query.py {column.guid}")
        if actual.dimension is not None and actual.dimension != DIMENSION_ID:
            problems.append(
                f"{column.attribute}: измерение {actual.dimension}, ожидалось {DIMENSION_ID}"
            )
    return problems
