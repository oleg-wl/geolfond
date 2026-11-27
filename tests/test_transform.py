"""Тесты преобразования ответа API в DataFrame."""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from geolfond.api import parse_table
from geolfond.errors import DataError
from geolfond.transform import EXTENDED_FIELD_ORDER, FIELD_ORDER, transform, validate
from helpers import DEFAULT_EXTENDED_ROW, DEFAULT_ROW, make_body, make_extended_body


def _table(rows: list[dict[str, Any]]):
    return parse_table(make_body(rows))


def test_columns_and_types(response_body: dict[str, Any]) -> None:
    df = transform(parse_table(response_body))

    assert list(df.columns) == list(FIELD_ORDER)
    assert len(df) == 5
    assert pd.api.types.is_datetime64_any_dtype(df["reg_date"])
    assert df["year"].dtype == "int16"
    assert df["asln_id"].dtype == "Int64"


def test_derived_fields_are_consistent(response_body: dict[str, Any]) -> None:
    df = transform(parse_table(response_body))

    assert df["year"].eq(df["reg_date"].dt.year).all()
    assert df["month"].eq(df["reg_date"].dt.strftime("%Y-%m")).all()
    assert df["asln_id"].notna().all()
    assert df["license_number"].is_unique


def test_asln_ids_extracted_from_link() -> None:
    df = transform(_table([DEFAULT_ROW]))

    assert df.loc[0, "asln_id"] == 159_700
    assert df.loc[0, "cat_type_code"] == "3"
    assert df.loc[0, "reg_date"] == pd.Timestamp("2024-03-15")
    assert df.loc[0, "month"] == "2024-03"


@pytest.mark.parametrize(
    ("number", "code", "name"),
    [
        ("КРР022422НП", "П", "Геологическое изучение"),
        ("ХМН01234НР", "Р", "Совмещённое пользование (изучение, разведка, добыча)"),
        ("ЧЕЛ00441ОЭ", "Э", "Разведка и добыча"),
        ("ТОМ01981ПД", "Д", "Другие виды работ"),
        # Незнакомая последняя буква — тоже «другие виды работ».
        ("АБВ00001НЮ", "Д", "Другие виды работ"),
        # Регистр буквы в номере не важен.
        ("крр022422нп", "П", "Геологическое изучение"),
    ],
)
def test_vid_rabot_from_last_letter(number: str, code: str, name: str) -> None:
    df = transform(_table([{**DEFAULT_ROW, "Лицензия": number}]))

    assert df.loc[0, "vid_rabot"] == code
    assert df.loc[0, "vid_rabot_name"] == name


def test_vid_rabot_follows_license_number() -> None:
    df = transform(_table([DEFAULT_ROW]))
    columns = list(df.columns)

    assert columns[columns.index("license_number") + 1] == "vid_rabot"
    assert columns[columns.index("vid_rabot") + 1] == "vid_rabot_name"
    assert not any("vid_rabot" in problem for problem in validate(df))


def test_vid_rabot_is_empty_on_empty_result() -> None:
    df = transform(parse_table(make_body([], record_count=0)))

    assert list(df.columns[:3]) == ["license_number", "vid_rabot", "vid_rabot_name"]


def test_cat_type_code_is_optional() -> None:
    row = {
        **DEFAULT_ROW,
        "Ссылка в АСЛН": "https://asln.rfgf.ru/?asln&auth=aesia&elid=9&id_lc=159701",
    }
    df = transform(_table([row]))

    assert df.loc[0, "asln_id"] == 159_701
    assert pd.isna(df.loc[0, "cat_type_code"])
    assert not any("cat_type_code" in problem for problem in validate(df))


def test_missing_link_makes_asln_id_empty() -> None:
    df = transform(_table([{**DEFAULT_ROW, "Ссылка в АСЛН": None}]))

    assert pd.isna(df.loc[0, "asln_id"])
    assert any("asln_id" in problem for problem in validate(df))


@pytest.mark.parametrize("value", ["15.03.2024", "2024-13-01", None])
def test_broken_date_raises(value: str | None) -> None:
    with pytest.raises(DataError, match="дату регистрации"):
        transform(_table([{**DEFAULT_ROW, "Дата регистрации лицензии": value}]))


def test_unknown_column_raises() -> None:
    body = make_body([{"Лицензия": "АБВ00001НЭ"}], cols=("Неизвестная колонка",))
    with pytest.raises(DataError, match="неизвестные колонки"):
        transform(parse_table(body))


def test_empty_result_is_handled() -> None:
    df = transform(parse_table(make_body([], record_count=0)))

    assert df.empty
    assert list(df.columns) == list(FIELD_ORDER)
    assert validate(df) == ["выборка пуста"]


def test_validate_reports_duplicates(response_body: dict[str, Any]) -> None:
    df = transform(parse_table(response_body))
    doubled = pd.concat([df, df.iloc[[0]]], ignore_index=True)

    problems = validate(doubled)
    assert any("дубликатов" in problem for problem in problems)


def test_validate_clean_fixture(response_body: dict[str, Any]) -> None:
    assert validate(transform(parse_table(response_body))) == []


def test_extended_columns_follow_basic() -> None:
    df = transform(parse_table(make_extended_body()))

    assert list(df.columns) == list(FIELD_ORDER) + list(EXTENDED_FIELD_ORDER)
    assert df.loc[0, "owner_full"] == DEFAULT_EXTENDED_ROW["Пользователь недр, ИНН и ОГРН"]
    assert df.loc[0, "agency"] == "Приволжскнедра"
    assert (
        df.loc[0, "area_status"]
        == "Участок недр, не относящийся к участкам недр федерального значения"
    )


def test_extended_dates_are_parsed() -> None:
    df = transform(parse_table(make_extended_body()))

    assert df.loc[0, "date_end"] == pd.Timestamp("2027-09-14")
    assert pd.isna(df.loc[0, "date_stop"])


def test_extended_fields_are_optional() -> None:
    df = transform(parse_table(make_body([DEFAULT_ROW])))

    assert list(df.columns) == list(FIELD_ORDER)


def test_validate_ignores_empty_extended_fields() -> None:
    assert validate(transform(parse_table(make_extended_body()))) == []
