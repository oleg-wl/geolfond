"""Живой тест API Роснедр. По умолчанию пропускается: ``uv run pytest -m network``."""

from __future__ import annotations

import pandas as pd
import pytest

from geolfond.api import AslnClient
from geolfond.query import ALL_COLUMNS, COLUMNS, Filters
from geolfond.transform import EXTENDED_FIELD_ORDER, FIELD_ORDER, transform, validate

pytestmark = pytest.mark.network


@pytest.fixture(scope="module")
def client() -> AslnClient:
    with AslnClient(timeout=120.0) as instance:
        yield instance


def test_count_and_page(client: AslnClient) -> None:
    total = client.count()
    table = client.fetch(limit=5)

    assert total > 20_000
    assert table.record_count == total
    assert table.cols == tuple(column.title for column in COLUMNS)
    assert table.row_count == 5

    df = transform(table)
    assert len(df) == 5
    assert validate(df) == []


def test_section_filter_narrows_selection(client: AslnClient) -> None:
    total = client.count()
    uvs = client.count(Filters(registry_section=("УВС",)))

    assert 0 < uvs < total


def test_extended_columns(client: AslnClient) -> None:
    table = client.fetch(limit=2, extended=True)

    assert table.cols == tuple(column.title for column in ALL_COLUMNS)
    df = transform(table)
    assert list(df.columns) == list(FIELD_ORDER) + list(EXTENDED_FIELD_ORDER)
    assert df["owner_full"].str.contains("ИНН").all()
    assert pd.api.types.is_datetime64_any_dtype(df["date_end"])
    assert validate(df) == []
