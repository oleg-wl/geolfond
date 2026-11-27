"""Тесты разбора структуры дашборда (на сохранённом ответе API, без сети)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from geolfond.errors import DataError
from geolfond.query import COLUMNS, DIMENSION_ID, MEASURE_GROUP_ID, SHEET_GUID, WIDGET_GUID
from geolfond.structure import check_dashboard, parse_dashboard

DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture(scope="module")
def result() -> dict[str, Any]:
    """Реальный ответ ``GetDashboardAggregateRoot+Query`` (сокращён до нужных полей)."""
    body = json.loads((DATA_DIR / "dashboard.json").read_text(encoding="utf-8"))
    return body["result"]


def _grid_columns(result: dict[str, Any]) -> list[dict[str, Any]]:
    sheet = result["sheets"][0]
    widget = next(item for item in sheet["widgets"] if item["guid"] == WIDGET_GUID)
    return widget["dataSettings"]["rawOlapSettings"]["measureGroup"]["columns"]


def test_parse_dashboard(result: dict[str, Any]) -> None:
    dashboard = parse_dashboard(result)

    assert dashboard.guid == "80c8b717806e4546a6c5414d04751efc"
    assert dashboard.name == "АСЛН_Действующие лицензии"
    assert dashboard.last_modified is not None
    assert [sheet.guid for sheet in dashboard.sheets] == [SHEET_GUID]

    found = dashboard.find_widget(WIDGET_GUID)
    assert found is not None
    _, widget = found
    assert widget.type == "DataGrid"
    assert widget.measure_group == MEASURE_GROUP_ID
    assert [column.attribute for column in widget.columns] == [
        column.attribute for column in COLUMNS
    ]
    assert [column.guid for column in widget.columns] == [column.guid for column in COLUMNS]
    assert widget.columns[0].dimension == DIMENSION_ID


def test_check_dashboard_accepts_current_structure(result: dict[str, Any]) -> None:
    assert check_dashboard(parse_dashboard(result)) == []


def test_check_dashboard_detects_guid_change(result: dict[str, Any]) -> None:
    raw = json.loads(json.dumps(result))
    _grid_columns(raw)[0]["guid"] = "0" * 32

    problems = check_dashboard(parse_dashboard(raw))

    assert problems == [
        f"{COLUMNS[0].attribute}: guid {'0' * 32}, в query.py {COLUMNS[0].guid}"
    ]


def test_check_dashboard_detects_missing_column(result: dict[str, Any]) -> None:
    raw = json.loads(json.dumps(result))
    columns = _grid_columns(raw)
    columns.pop()

    problems = check_dashboard(parse_dashboard(raw))

    assert problems == [f"в виджете нет колонки {COLUMNS[-1].attribute}"]


def test_check_dashboard_reports_missing_widget(result: dict[str, Any]) -> None:
    raw = json.loads(json.dumps(result))
    raw["sheets"][0]["widgets"] = []

    problems = check_dashboard(parse_dashboard(raw))

    assert problems == [f"на дашборде нет виджета {WIDGET_GUID}"]


def test_parse_dashboard_rejects_empty_sheets() -> None:
    with pytest.raises(DataError, match="нет листов"):
        parse_dashboard({"sheets": []})
