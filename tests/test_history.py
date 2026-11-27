"""Тесты истории лицензирования: координаты, цепочки переоформлений, книга Excel."""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from geolfond.errors import DataError
from geolfond.history import (
    CHAIN_FIELDS,
    LICENSE_FIELDS,
    POINT_FIELDS,
    build_chains,
    build_history,
    extreme_points,
    link_chains,
    owner_parts,
    parse_related,
    prepare,
    status_detail,
    summarize,
    to_degrees,
)

COORDS_SOUTH = (
    "Участок 1.\n\nТип пространственного объекта - Полигон\n\n"
    "№ точки  Ш(гр,мин,сек)       Д(гр,мин,сек)\n\n"
    "1        45°12'51.766\"N      41°46'23.028\"Е\n\n"
    "2        45°13'6.766\"N       41°46'46.028\"Е\n"
)
#: Широта «9°…» лексикографически больше «45°…», но севернее всё равно 45°.
COORDS_WITH_NINE = "9°30'0.000\"N  60°0'0.000\"Е\n45°0'0.000\"N  40°0'0.000\"Е"
#: Треугольник: север и запад в разных точках, долгота западная с «В».
COORDS_CROSS = (
    "1        45°0'0.000\"N       40°0'0.000\"E\n"
    "2        44°0'0.000\"N       41°0'0.000\"E\n"
    "3        43°0'0.000\"N       39°0'0.000\"В\n"
)

PREV_A = '<a class="АБВ00001НЭ" href="https://asln.rfgf.ru/?asln&id_lc=1">АБВ00001НЭ</a>'
FORW_B = '<a href="https://bi.rfgf.ru/viewer?ID=2">АБВ00002НЭ</a> от 01.02.2016'
PREV_B = (
    '<a class="АБВ00002НЭ" href="https://asln.rfgf.ru/?asln&id_lc=2">АБВ00002НЭ</a> от 01.02.2016'
)
FORW_C = '<a href="https://bi.rfgf.ru/viewer?ID=3">АБВ00003НЭ</a> от 03.03.2020'


def frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    """DataFrame с колонками ``transform`` — по умолчанию одна действующая лицензия."""
    base: dict[str, Any] = {
        "license_number": "АБВ00001НЭ",
        "reg_date": pd.Timestamp("2010-01-01"),
        "status": "Действует",
        "authority_level": "Роснедра",
        "registry_section": "УВС",
        "mineral_group": "Углеводородное сырье",
        "registry_type": "УВС",
        "state": "Тестовская область",
        "name": "Тестовый участок",
        "mineral_type": "нефть",
        "owner_full": (
            'ОБЩЕСТВО С ОГРАНИЧЕННОЙ ОТВЕТСТВЕННОСТЬЮ "РОМАШКА".'
            " ИНН: 1234567890. ОГРН: 1111111111111"
        ),
        "coords": COORDS_SOUTH,
        "prew_full": None,
        "forw_full": None,
        "ordered": None,
        "date_stop": None,
        "date_end": pd.Timestamp("2030-01-01"),
        "asln_link": "https://asln.rfgf.ru/?asln&auth=aesia&id_lc=1",
    }
    return pd.DataFrame([{**base, **row} for row in rows])


def test_to_degrees_converts_minutes_and_seconds() -> None:
    assert to_degrees("""45°12'51.766""") == pytest.approx(45.214379, abs=1e-6)
    assert to_degrees("""-45°0'0.000""") == pytest.approx(-45.0)


def test_extreme_points_chooses_max_latitude() -> None:
    extremes = extreme_points(COORDS_SOUTH)

    assert extremes is not None
    assert extremes.north == pytest.approx((45.218546, 41.779452), abs=1e-6)
    assert extremes.south == pytest.approx((45.214379, 41.773063), abs=1e-6)


def test_extreme_points_ignore_string_order() -> None:
    """Старый код сортировал координаты как строки и выбирал «9°…» вместо «45°…»."""
    extremes = extreme_points(COORDS_WITH_NINE)

    assert extremes is not None
    assert extremes.north == pytest.approx((45.0, 40.0))


def test_extreme_points_handle_east_and_west() -> None:
    east = extreme_points("""45°0'0.000"N  41°0'0.000"E""")
    west = extreme_points("""45°0'0.000"N  41°0'0.000"В""")

    assert east is not None
    assert west is not None
    assert east.north == pytest.approx((45.0, 41.0))
    assert west.north == pytest.approx((45.0, -41.0))


def test_extreme_points_choose_each_side() -> None:
    extremes = extreme_points(COORDS_CROSS)

    assert extremes is not None
    assert extremes.north == pytest.approx((45.0, 40.0))
    assert extremes.south == pytest.approx((43.0, -39.0))
    assert extremes.west == pytest.approx((43.0, -39.0))
    assert extremes.east == pytest.approx((44.0, 41.0))


def test_extreme_points_are_independent() -> None:
    """Северная и западная точки — разные вершины: каждая ищется по своей оси."""
    extremes = extreme_points(COORDS_WITH_NINE)

    assert extremes is not None
    assert extremes.north == pytest.approx((45.0, 40.0))
    assert extremes.south == pytest.approx((9.5, 60.0))
    assert extremes.west == pytest.approx((45.0, 40.0))
    assert extremes.east == pytest.approx((9.5, 60.0))


@pytest.mark.parametrize("value", [None, "", "нет координат", 123])
def test_extreme_points_return_none(value: object) -> None:
    assert extreme_points(value) is None


def test_parse_related_extracts_license_and_date() -> None:
    number, date = parse_related(FORW_B)

    assert number == "АБВ00002НЭ"
    assert date == pd.Timestamp("2016-02-01")


def test_parse_related_without_date() -> None:
    number, date = parse_related(PREV_A)

    assert number == "АБВ00001НЭ"
    assert date is None


@pytest.mark.parametrize("value", [None, "", "<a href='#'>ссылка</a>"])
def test_parse_related_returns_empty(value: object) -> None:
    assert parse_related(value) == (None, None)


def test_owner_parts_cleans_name_and_inn() -> None:
    owner = (
        'ОБЩЕСТВО С ОГРАНИЧЕННОЙ ОТВЕТСТВЕННОСТЬЮ "ГАЗПРОМ ПХГ".'
        " ИНН: 5003065767. ОГРН: 1075003001820"
    )

    assert owner_parts(owner) == ("ООО ГАЗПРОМ ПХГ", "5003065767")


def test_owner_parts_without_inn() -> None:
    assert owner_parts('АКЦИОНЕРНОЕ ОБЩЕСТВО "ТЕСТ"') == ("АО ТЕСТ", None)


@pytest.mark.parametrize("value", [None, "", "   "])
def test_owner_parts_returns_empty(value: object) -> None:
    assert owner_parts(value) == (None, None)


def test_status_detail_from_ordered() -> None:
    assert status_detail("Приостановление:\nПриказ", None) == "Приостановление"


def test_status_detail_falls_back_to_date_stop() -> None:
    assert status_detail(None, pd.Timestamp("2015-01-01")) == "Лицензия сдана"
    assert status_detail(None, None) is None


def test_prepare_drops_heavy_coords() -> None:
    prepared = prepare(frame([{}]))

    assert "coords" not in prepared.columns
    assert set(POINT_FIELDS) <= set(prepared.columns)
    assert prepared.loc[0, "north_lat"] == pytest.approx(45.218546, abs=1e-6)
    assert prepared.loc[0, "south_lat"] == pytest.approx(45.214379, abs=1e-6)
    assert prepared.loc[0, "west_lon"] == pytest.approx(41.773063, abs=1e-6)
    assert prepared.loc[0, "east_lon"] == pytest.approx(41.779452, abs=1e-6)
    assert prepared.loc[0, "owner"] == "ООО РОМАШКА"
    assert prepared.loc[0, "inn"] == "1234567890"


def test_prepare_adds_vid_rabot() -> None:
    prepared = prepare(frame([{"license_number": "ХМН01234НР"}]))

    assert list(LICENSE_FIELDS[:3]) == ["license_number", "vid_rabot", "vid_rabot_name"]
    assert prepared.loc[0, "vid_rabot"] == "Р"
    assert prepared.loc[0, "vid_rabot_name"].startswith("Совмещённое пользование")


def test_build_history_keeps_vid_rabot() -> None:
    licenses, _ = build_history([frame([{}])])

    assert licenses.loc[0, "vid_rabot"] == "Э"
    assert licenses.loc[0, "vid_rabot_name"] == "Разведка и добыча"


def test_prepare_requires_extended_columns() -> None:
    page = frame([{}]).drop(columns=["coords"])

    with pytest.raises(DataError, match="дополнительные колонки"):
        prepare(page)


def test_build_history_links_chain() -> None:
    rows = [
        {
            "license_number": "АБВ00001НЭ",
            "reg_date": pd.Timestamp("2010-01-01"),
            "status": "Аннулирована",
            "forw_full": FORW_B,
        },
        {
            "license_number": "АБВ00002НЭ",
            "reg_date": pd.Timestamp("2016-02-01"),
            "status": "Аннулирована",
            "prew_full": PREV_A,
            "forw_full": FORW_C,
            "owner_full": 'ОБЩЕСТВО С ОГРАНИЧЕННОЙ ОТВЕТСТВЕННОСТЬЮ "ЛЮТИК". ИНН: 9999999999',
        },
        {
            "license_number": "АБВ00003НЭ",
            "reg_date": pd.Timestamp("2020-03-03"),
            "prew_full": PREV_B,
            "coords": COORDS_WITH_NINE,
        },
    ]

    licenses, chains = build_history([frame(rows)])
    by_number = licenses.set_index("license_number")

    assert len(licenses) == 3
    assert (by_number["chain"] == "АБВ00001НЭ").all()
    assert by_number["chain_step"].tolist() == [1, 2, 3]
    assert by_number["chain_length"].tolist() == [3, 3, 3]
    assert by_number.loc["АБВ00002НЭ", "prev_license"] == "АБВ00001НЭ"
    assert by_number.loc["АБВ00003НЭ", "prev_date"] == pd.Timestamp("2016-02-01")
    assert by_number.loc["АБВ00002НЭ", "prev_owner"] == "ООО РОМАШКА"
    assert by_number.loc["АБВ00003НЭ", "prev_owner"] == "ООО ЛЮТИК"
    assert by_number["last"].tolist() == [False, False, True]

    assert len(chains) == 1
    chain = chains.iloc[0]
    assert list(chains.columns) == list(CHAIN_FIELDS)
    assert chain["n_licenses"] == 3
    assert chain["licenses"] == "АБВ00001НЭ; АБВ00002НЭ; АБВ00003НЭ"
    assert chain["owners"] == "ООО РОМАШКА; ООО ЛЮТИК"
    assert chain["last_license"] == "АБВ00003НЭ"
    assert chain["owner"] == "ООО РОМАШКА"
    assert chain["north_lat"] == pytest.approx(45.218546, abs=1e-6)
    assert chain["south_lat"] == pytest.approx(45.214379, abs=1e-6)
    assert chain["east_lon"] == pytest.approx(41.779452, abs=1e-6)


def test_build_history_keeps_unlinked_licenses() -> None:
    licenses, chains = build_history([frame([{}])])

    assert licenses.loc[0, "chain"] == "АБВ00001НЭ"
    assert licenses.loc[0, "chain_length"] == 1
    assert chains.loc[0, "n_licenses"] == 1


def test_link_chains_survives_cycle() -> None:
    rows = [
        {"license_number": "АБВ00001НЭ", "prew_full": PREV_B},
        {"license_number": "АБВ00002НЭ", "prew_full": PREV_A},
    ]

    licenses, chains = build_history([frame(rows)])

    assert licenses["chain"].nunique() == 1
    assert len(chains) == 1
    assert chains.loc[0, "n_licenses"] == 2


def test_self_reference_is_ignored() -> None:
    """В данных бывает «предыдущая лицензия» с тем же номером — это не связь."""
    rows = [{"license_number": "МАГ00223БЭ", "prew_full": "<a>МАГ00223БЭ</a>"}]

    licenses, chains = build_history([frame(rows)])

    assert licenses.loc[0, "chain"] == "МАГ00223БЭ"
    assert pd.isna(licenses.loc[0, "prev_license"])
    assert pd.isna(licenses.loc[0, "prev_owner"])
    assert chains.loc[0, "n_licenses"] == 1


def test_build_history_without_pages() -> None:
    licenses, chains = build_history([])

    assert licenses.empty
    assert chains.empty
    assert list(licenses.columns) == list(LICENSE_FIELDS)
    assert list(chains.columns) == list(CHAIN_FIELDS)


def test_build_history_keeps_duplicate_numbers() -> None:
    """Один номер может встречаться в двух реестрах — это разные записи, их не удаляем."""
    licenses, chains = build_history([frame([{}, {}])])

    assert len(licenses) == 2
    assert licenses["chain_step"].tolist() == [1, 1]
    assert licenses["chain_length"].tolist() == [1, 1]
    assert chains.loc[0, "n_licenses"] == 1


def test_link_chains_on_empty_frame() -> None:
    empty = frame([{}]).iloc[0:0]

    assert list(link_chains(empty).columns) == list(LICENSE_FIELDS)
    assert list(build_chains(empty).columns) == list(CHAIN_FIELDS)


def test_summarize_reports_counts() -> None:
    licenses, chains = build_history([frame([{}])])
    summary = summarize(licenses, chains)

    assert list(summary.columns) == ["показатель", "значение"]
    values = dict(zip(summary["показатель"], summary["значение"], strict=True))
    assert values["Всего лицензий"] == 1
    assert values["Уникальных номеров лицензий"] == 1
    assert values["Цепочек переоформлений"] == 1
    assert values["Лицензий с координатами"] == 1
    assert values["Статус: Действует"] == 1
