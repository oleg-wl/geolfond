"""Тесты построения payload (офлайн, без сети)."""

from __future__ import annotations

from typing import Any

import pytest

from geolfond.query import (
    COLUMNS,
    DEFAULT_AUTHORITY_LEVELS,
    DEFAULT_STATUSES,
    EXTENDED_COLUMNS,
    Filters,
    build_payload,
)


def test_default_payload_matches_dashboard_request(reference_payload: dict[str, Any]) -> None:
    """Payload по умолчанию повторяет запрос дашборда Роснедр."""
    assert build_payload(limit=1000) == reference_payload


def test_payload_has_all_columns() -> None:
    columns = build_payload(limit=10)["RawOlapSettings"]["measureGroup"]["columns"]
    assert [column["attributeId"] for column in columns] == [c.attribute for c in COLUMNS]
    assert all({"type", "kind", "guid", "dimensionId"} <= column.keys() for column in columns)
    assert all(column["dimensionId"]["value"] == "Litsenziya_ASLN_s_ID" for column in columns)


def test_payload_is_independent() -> None:
    first = build_payload(limit=10)
    first["RawOlapSettings"]["measureGroup"]["columns"].clear()
    first["RawOlapSettings"]["lazyLoadOptions"]["limit"] = 0

    second = build_payload(limit=10)
    assert len(second["RawOlapSettings"]["measureGroup"]["columns"]) == len(COLUMNS)
    assert second["RawOlapSettings"]["lazyLoadOptions"]["limit"] == 10


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"limit": 0}, "limit"),
        ({"limit": 10, "offset": -1}, "offset"),
        ({"limit": 10, "sort_order": 2}, "sort_order"),
    ],
)
def test_invalid_arguments(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        build_payload(**kwargs)


def test_offset_and_sort_go_to_lazy_load_options() -> None:
    options = build_payload(limit=5, offset=100, sort_column=2, sort_order=1)[
        "RawOlapSettings"
    ]["lazyLoadOptions"]
    assert options == {"columnSorts": [{"columnindex": 2, "order": 1}], "offset": 100, "limit": 5}


def test_filters_default_values() -> None:
    filters = Filters()
    assert filters.authority_level == DEFAULT_AUTHORITY_LEVELS
    assert filters.status == DEFAULT_STATUSES
    assert [name for name, _ in filters.items()] == ["authority_level", "status"]


def test_filters_narrow_payload() -> None:
    filters = Filters(registry_section=("УВС",), status=("Действует",))
    items = build_payload(limit=5, filters=filters)["RawOlapSettings"]["measureGroup"]["filters"][0]

    assert [item["attributeId"] for item in items] == [
        "terr_authority",
        "lc_time_status",
        "lic_lc_cat_type_abr",
    ]
    by_attribute = {item["attributeId"]: item["selectedFilterValues"] for item in items}
    assert by_attribute["lic_lc_cat_type_abr"] == ["УВС"]
    assert by_attribute["lc_time_status"] == ["Действует"]
    assert all(item["useExcluding"] is False for item in items)


def test_filters_can_be_disabled() -> None:
    filters = Filters(authority_level=(), status=())
    assert build_payload(limit=5, filters=filters)["RawOlapSettings"]["measureGroup"]["filters"] == []


def test_unknown_filter_value_rejected() -> None:
    with pytest.raises(ValueError, match="неизвестные значения"):
        Filters(registry_section=("Нет такого раздела",))


def test_filters_are_immutable() -> None:
    filters = Filters(registry_section=("УВС",))
    with pytest.raises(AttributeError):
        filters.registry_section = ()  # type: ignore[misc]


def test_extended_payload_appends_registry_columns() -> None:
    """``extended=True`` добавляет поля карточки лицензии после базовых."""
    basic = build_payload(limit=10)
    extended = build_payload(limit=10, extended=True)

    basic_columns = basic["RawOlapSettings"]["measureGroup"]["columns"]
    extended_columns = extended["RawOlapSettings"]["measureGroup"]["columns"]

    assert [column["attributeId"] for column in extended_columns] == [
        column.attribute for column in COLUMNS + EXTENDED_COLUMNS
    ]
    assert extended_columns[: len(basic_columns)] == basic_columns
    assert len({column["guid"] for column in extended_columns}) == len(extended_columns)
    assert all(column["dimensionId"]["value"] == "Litsenziya_ASLN_s_ID" for column in extended_columns)


def test_extended_keeps_sort_on_basic_column() -> None:
    """Сортировка остаётся по ``Tip_reestra``: по текстовым полям сортировать нельзя."""
    options = build_payload(limit=10, extended=True)["RawOlapSettings"]["lazyLoadOptions"]

    assert options["columnSorts"] == [{"columnindex": len(COLUMNS) - 1, "order": 0}]


def test_column_titles_and_fields_are_unique() -> None:
    titles = [column.title for column in COLUMNS + EXTENDED_COLUMNS]
    fields = [column.field for column in COLUMNS + EXTENDED_COLUMNS]

    assert len(set(titles)) == len(titles)
    assert len(set(fields)) == len(fields)
