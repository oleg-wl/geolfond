"""Преобразование сырого ответа API в DataFrame."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Final
from urllib.parse import parse_qs, urlsplit

import pandas as pd

from .api import RawTable
from .errors import DataError
from .query import TITLE_TO_FIELD

log = logging.getLogger(__name__)

#: Порядок колонок в итоговой таблице. ``vid_rabot`` и ``vid_rabot_name`` —
#: не колонки дашборда, а вычисляемый вид работ (см. :func:`vid_rabot_columns`).
FIELD_ORDER: tuple[str, ...] = (
    "license_number",
    "vid_rabot",
    "vid_rabot_name",
    "reg_date",
    "year",
    "month",
    "authority_level",
    "status",
    "registry_section",
    "mineral_group",
    "registry_type",
    "asln_id",
    "cat_type_code",
    "asln_link",
)

#: Дополнительные поля реестра (запрашиваются с ``extended=True``).
#: Имена соответствуют словарю ``cols.py``; ``status`` из него занят статусом
#: лицензии, поэтому «Статус участка недр» называется ``area_status``.
EXTENDED_FIELD_ORDER: tuple[str, ...] = (
    "mineral_type",
    "state",
    "name",
    "owner_full",
    "coords",
    "forw_full",
    "prew_full",
    "doc_details",
    "agency",
    "area_status",
    "purpose",
    "image",
    "link",
    "changes",
    "ordered",
    "date_stop",
    "date_end",
    "stop_end_conditions",
)

#: Дополнительные поля-даты: приводим к datetime, пустые значения — NaT.
EXTENDED_DATE_FIELDS: tuple[str, ...] = ("date_stop", "date_end")

#: Виды работ по последней букве номера лицензии: ``КРР022422НП`` -> ``П``,
#: ``ЧЕЛ00441ОЭ`` -> ``Э``. Код, которого нет в словаре, считается «другим»
#: видом работ (:data:`VID_RABOT_OTHER`).
VID_RABOT: Final[dict[str, str]] = {
    "П": "Геологическое изучение",
    "Р": "Совмещённое пользование (изучение, разведка, добыча)",
    "Э": "Разведка и добыча",
    "Д": "Другие виды работ",
}

#: Код вида работ для лицензий с незнакомой последней буквой.
VID_RABOT_OTHER: Final = "Д"

#: Последняя кириллическая буква номера лицензии — код вида работ.
LAST_LETTER_PATTERN: Final = r"([А-ЯЁ])(?=[^А-ЯЁ]*$)"

#: Колонки, которые не должны быть пустыми. ``cat_type_code`` не входит:
#: в части ссылок АСЛН этого параметра нет. ``vid_rabot``/``vid_rabot_name``
#: тоже не проверяются: они вычисляются и заполняются всегда.
REQUIRED_FIELDS: tuple[str, ...] = tuple(
    f for f in FIELD_ORDER if f not in ("cat_type_code", "vid_rabot", "vid_rabot_name")
)

#: Поля, которые вычисляются из ответа API, а не приходят готовыми.
DERIVED_FIELDS: tuple[str, ...] = (
    "vid_rabot",
    "vid_rabot_name",
    "year",
    "month",
    "asln_id",
    "cat_type_code",
)


def _ordered_fields(columns: Iterable[str]) -> tuple[str, ...]:
    """Поля таблицы в каноническом порядке: сначала базовые, затем расширенные."""
    names = set(columns)
    known = {*FIELD_ORDER, *EXTENDED_FIELD_ORDER}
    extra = [name for name in names if name not in known]
    if extra:
        raise DataError("API вернул неизвестные поля: " + ", ".join(sorted(extra)))
    return tuple(name for name in (*FIELD_ORDER, *EXTENDED_FIELD_ORDER) if name in names)


def to_dataframe(table: RawTable) -> pd.DataFrame:
    """Переименовать колонки ответа API в поля :data:`FIELD_ORDER`."""
    unknown = [title for title in table.cols if title not in TITLE_TO_FIELD]
    if unknown:
        raise DataError("API вернул неизвестные колонки: " + ", ".join(unknown))
    data = {
        TITLE_TO_FIELD[title]: pd.Series(list(column))
        for title, column in zip(table.cols, table.values, strict=True)
    }
    return pd.DataFrame(data).astype("string")


def _asln_params(link: object) -> dict[str, str]:
    """Разобрать параметры ссылки вида ``https://asln.rfgf.ru/?asln&...&id_lc=159700``."""
    if not isinstance(link, str) or not link:
        return {}
    query = parse_qs(urlsplit(link).query, keep_blank_values=True)
    return {key: values[0] for key, values in query.items() if values}


def vid_rabot_columns(numbers: pd.Series) -> dict[str, pd.Series]:
    """Код вида работ и его расшифровка по последней букве номера лицензии.

    В государственном регистрационном номере последняя буква — код вида работ:
    ``КРР022422НП`` -> ``П`` («Геологическое изучение»), ``ЧЕЛ00441ОЭ`` -> ``Э``
    («Разведка и добыча»). Буквы, которых нет в :data:`VID_RABOT`, и номера без
    буквенного хвоста относятся к «другим видам работ» (``Д``).
    """
    last = numbers.astype("string").str.upper().str.extract(LAST_LETTER_PATTERN, expand=False)
    code = last.where(last.isin(list(VID_RABOT)), VID_RABOT_OTHER).astype("string")
    return {
        "vid_rabot": code,
        "vid_rabot_name": code.map(VID_RABOT).astype("string"),
    }


def transform(table: RawTable) -> pd.DataFrame:
    """Собрать итоговый DataFrame: переименование, даты, производные поля."""
    df = to_dataframe(table)
    if df.empty:
        log.warning("API вернул пустую выборку")
        return df.reindex(columns=_ordered_fields({*df.columns, *DERIVED_FIELDS}))

    for name, values in vid_rabot_columns(df["license_number"]).items():
        df[name] = values

    reg_date = pd.to_datetime(df["reg_date"], format="%Y-%m-%d", errors="coerce")
    broken = int(reg_date.isna().sum())
    if broken:
        examples = ", ".join(str(value) for value in df.loc[reg_date.isna(), "reg_date"].head(3))
        raise DataError(f"не удалось разобрать дату регистрации в {broken} строках: {examples}")
    df["reg_date"] = reg_date
    df["year"] = reg_date.dt.year.astype("int16")
    df["month"] = reg_date.dt.strftime("%Y-%m")

    params = df["asln_link"].map(_asln_params)
    df["asln_id"] = pd.to_numeric(
        params.map(lambda item: item.get("id_lc")), errors="coerce"
    ).astype("Int64")
    df["cat_type_code"] = params.map(lambda item: item.get("code_lc_cat_type")).astype("string")

    for name in EXTENDED_DATE_FIELDS:
        if name in df.columns:
            df[name] = pd.to_datetime(df[name], format="%Y-%m-%d", errors="coerce")

    return df.loc[:, _ordered_fields(df.columns)]


def validate(df: pd.DataFrame) -> list[str]:
    """Проверить целостность таблицы и вернуть список замечаний (не исключений)."""
    problems: list[str] = []
    if df.empty:
        problems.append("выборка пуста")
        return problems

    missing = [field for field in FIELD_ORDER if field not in df.columns]
    if missing:
        raise DataError("в таблице нет колонок: " + ", ".join(missing))

    duplicates = int(df["license_number"].duplicated().sum())
    if duplicates:
        problems.append(f"дубликатов номеров лицензий: {duplicates}")

    for field in REQUIRED_FIELDS:
        empty = int(df[field].isna().sum())
        if empty:
            problems.append(f"пустых значений в {field}: {empty}")
    return problems
