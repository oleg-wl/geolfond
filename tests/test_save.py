"""Тесты сохранения выгрузки."""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import pytest

from geolfond.api import parse_table
from geolfond.errors import SaveError
from geolfond.save import EXCEL_CELL_LIMIT, save, save_workbook
from geolfond.transform import transform


@pytest.fixture
def df(response_body: dict[str, Any]) -> pd.DataFrame:
    return transform(parse_table(response_body))


def test_save_all_formats(tmp_path, df: pd.DataFrame) -> None:
    paths = save(df, out_dir=tmp_path, formats=("xlsx", "csv", "json"), dated=False)

    assert [path.name for path in paths] == [
        "asln_licenses.xlsx",
        "asln_licenses.csv",
        "asln_licenses.json",
    ]
    assert all(path.exists() and path.stat().st_size > 0 for path in paths)

    csv_back = pd.read_csv(paths[1], sep=";", encoding="utf-8-sig")
    assert len(csv_back) == len(df)
    assert csv_back.loc[0, "license_number"] == df.loc[0, "license_number"]

    json_back = json.loads(paths[2].read_text(encoding="utf-8"))
    assert len(json_back) == len(df)
    assert json_back[0]["license_number"] == df.loc[0, "license_number"]
    assert json_back[0]["reg_date"].startswith(str(df.loc[0, "reg_date"].year))

    xlsx_back = pd.read_excel(paths[0])
    assert len(xlsx_back) == len(df)
    assert list(xlsx_back.columns) == list(df.columns)


def test_default_name_is_dated(tmp_path, df: pd.DataFrame) -> None:
    paths = save(df, out_dir=tmp_path, formats=("json",))

    assert paths[0].stem.startswith("asln_licenses_")
    assert len(paths[0].stem) == len("asln_licenses_YYYYMMDD")


def test_out_dir_is_created(tmp_path, df: pd.DataFrame) -> None:
    target = tmp_path / "nested" / "data"
    paths = save(df, out_dir=target, formats=("csv",))

    assert target.is_dir()
    assert paths[0].parent == target


@pytest.mark.parametrize("formats", [("parquet",), ()])
def test_bad_formats(tmp_path, df: pd.DataFrame, formats: tuple[str, ...]) -> None:
    with pytest.raises(SaveError):
        save(df, out_dir=tmp_path, formats=formats)


def test_unwritable_dir(tmp_path, df: pd.DataFrame) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("не каталог", encoding="utf-8")

    with pytest.raises(SaveError, match="каталог"):
        save(df, out_dir=blocker, formats=("csv",))


def test_excel_truncates_long_cells(tmp_path, df: pd.DataFrame) -> None:
    """Длинные значения (координаты участков) обрезаются до лимита ячейки Excel."""
    long_value = "Ж" * (EXCEL_CELL_LIMIT + 100)
    df = df.copy()
    df.loc[0, "license_number"] = long_value

    paths = save(df, out_dir=tmp_path, formats=("xlsx",), dated=False)
    back = pd.read_excel(paths[0])

    assert len(back.loc[0, "license_number"]) == EXCEL_CELL_LIMIT
    assert df.loc[0, "license_number"] == long_value


def test_save_workbook_writes_all_sheets(tmp_path) -> None:
    licenses = pd.DataFrame(
        {"license_number": ["АБВ00001НЭ"], "reg_date": [pd.Timestamp("2020-01-01")]}
    )
    chains = pd.DataFrame({"chain": ["АБВ00001НЭ"], "n_licenses": [1]})
    summary = pd.DataFrame({"показатель": ["Всего лицензий"], "значение": [1]})

    path = save_workbook(
        (("Лицензии", licenses), ("Цепочки", chains), ("Сводка", summary)),
        out_dir=tmp_path,
        name="asln_history",
        dated=False,
    )

    assert path.name == "asln_history.xlsx"
    book = pd.read_excel(path, sheet_name=None)
    assert list(book) == ["Лицензии", "Цепочки", "Сводка"]
    assert book["Лицензии"].loc[0, "license_number"] == "АБВ00001НЭ"
    assert book["Лицензии"].loc[0, "reg_date"] == pd.Timestamp("2020-01-01")
    assert book["Цепочки"].loc[0, "n_licenses"] == 1
    assert book["Сводка"].loc[0, "значение"] == 1


def test_save_workbook_truncates_long_cells(tmp_path) -> None:
    long_value = "Ж" * (EXCEL_CELL_LIMIT + 10)
    frame = pd.DataFrame({"text": [long_value, None], "number": [1, 2]})

    path = save_workbook((("Лист", frame),), out_dir=tmp_path, name="probe_history", dated=False)
    back = pd.read_excel(path)

    assert len(back.loc[0, "text"]) == EXCEL_CELL_LIMIT
    assert pd.isna(back.loc[1, "text"])


def test_save_workbook_replaces_previous_file_atomically(tmp_path) -> None:
    """Прежняя книга подменяется целиком, временный файл не остаётся на диске."""
    target = tmp_path / "asln_history.xlsx"
    target.write_text("прошлая версия", encoding="utf-8")

    path = save_workbook(
        (("Лист", pd.DataFrame({"a": [1]})),),
        out_dir=tmp_path,
        name="asln_history",
        dated=False,
    )

    assert path == target
    assert [item.name for item in tmp_path.iterdir()] == ["asln_history.xlsx"]
    assert pd.read_excel(path).shape == (1, 1)


def test_save_workbook_requires_sheets(tmp_path) -> None:
    with pytest.raises(SaveError, match="лист"):
        save_workbook((), out_dir=tmp_path, name="probe_history")


def test_save_workbook_unwritable_dir(tmp_path) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("не каталог", encoding="utf-8")

    with pytest.raises(SaveError, match="каталог"):
        save_workbook((("Лист", pd.DataFrame({"a": [1]})),), out_dir=blocker, name="probe")
