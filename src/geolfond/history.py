"""История лицензирования: крайние точки участка и цепочки переоформлений.

Модуль повторяет обработку прежнего ``Parser/datatr/transformer.py``:

* из координат участка (``coords``) берутся **крайние точки** — самая северная,
  южная, западная и восточная;
* из ``prew_full``/``forw_full`` извлекаются номера связанных лицензий и их даты —
  сервер отдаёт их HTML-ссылками вида ``<a ...>ТОМ01981ПД</a> от 19.06.2015``;
* владелец недр очищается от ИНН/ОГРН, организационно-правовая форма сокращается;
* вид работ (``vid_rabot``) определяется по последней букве номера лицензии, его
  расшифровка пишется рядом (``vid_rabot_name``): ``П`` — геологическое изучение,
  ``Р`` — совмещённое пользование, ``Э`` — разведка и добыча, ``Д`` — другие виды
  работ (сюда же попадают незнакомые коды);
* лицензии связываются в цепочки переоформлений: у каждой есть корневая лицензия
  (``chain``), шаг в цепочке (``chain_step``) и длина цепочки (``chain_length``),
  поэтому видно всю историю выдачи по одному участку — от первой лицензии до
  последней, включая аннулированные.

Отличия от старой обработки: крайние точки определяются по десятичным градусам
(раньше координаты сортировались как строки, поэтому «9°…» оказывалось севернее
«45°…»), а пустые и нестандартные координаты не роняют выгрузку.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from typing import Final, NamedTuple

import pandas as pd

from .errors import DataError
from .transform import vid_rabot_columns

log = logging.getLogger(__name__)

#: Номер лицензии в тексте: ``ЧЕЛ00441ОЭ``, ``ТОМ01981ПД``, ``ЛУГ024684ВЭ``.
LICENSE_PATTERN: Final = re.compile(r"[А-ЯЁ]+[0-9]+[-А-ЯЁ]+")

#: Дата в HTML-ссылках сервера: «…</a> от 19.06.2015».
DATE_PATTERN: Final = re.compile(r"от\s+(\d{2}\.\d{2}\.\d{4})")

#: Пара координат «широта долгота» в формате град-мин-сек, например
#: ``45°12'51.766"N      41°46'23.028"Е`` (долгота бывает с кириллической «Е»).
POINT_PATTERN: Final = re.compile(
    r"""(?P<lat>-?\d+°\d+'[\d.]+)"\s*(?P<ns>[NС])\s*"""
    r"""(?P<lon>-?\d+°\d+'[\d.]+)"\s*(?P<ew>[EЕВ])"""
)

#: ИНН владельца недр: «ИНН: 8617021710».
INN_PATTERN: Final = re.compile(r"ИНН[:\s]*(\d{10,12})")
INN_FALLBACK_PATTERN: Final = re.compile(r"(\d{10,12})")

#: Хвост «ИНН: … ОГРН: …» в названии владельца.
INN_TAIL_PATTERN: Final = re.compile(r"[.;,]?\s*ИНН\b.*$", re.DOTALL)

#: Кавычки в названии владельца: убираются, как в старом ``transformer.py``.
QUOTES_PATTERN: Final = re.compile(r"[\"'«»]")

#: Причина прекращения/ограничения права пользования недрами (поле ``ordered``).
STATUS_DETAIL_PATTERN: Final = re.compile(r"(Аннулирование|Приостановление|Ограничение)")

#: Организационно-правовые формы -> сокращения (как в старом ``transformer.py``).
#: Порядок важен: сначала длинные формы, иначе «АКЦИОНЕРНОЕ ОБЩЕСТВО» испортит
#: «ПУБЛИЧНОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО».
LEGAL_FORMS: Final[dict[str, str]] = {
    "ЗАКРЫТОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО": "ЗАО",
    "ИНДИВИДУАЛЬНЫЙ ПРЕДПРИНИМАТЕЛЬ": "ИП",
    "НЕПУБЛИЧНОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО": "НПАО",
    "ОБЩЕСТВО С ОГРАНИЧЕННОЙ ОТВЕТСТВЕННОСТЬЮ": "ООО",
    "ОТКРЫТОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО": "ОАО",
    "ПУБЛИЧНОЕ АКЦИОНЕРНОЕ ОБЩЕСТВО": "ПАО",
    "ФЕДЕРАЛЬНОЕ ГОСУДАРСТВЕННОЕ БЮДЖЕТНОЕ УЧРЕЖДЕНИЕ": "ФГБУ",
    "ФЕДЕРАЛЬНОЕ ГОСУДАРСТВЕННОЕ УНИТАРНОЕ ГЕОЛОГИЧЕСКОЕ ПРЕДПРИЯТИЕ": "ФГУ ГП",
    "ФЕДЕРАЛЬНОЕ ГОСУДАРСТВЕННОЕ УНИТАРНОЕ ПРЕДПРИЯТИЕ": "ФГУП",
    "АКЦИОНЕРНОЕ ОБЩЕСТВО": "АО",
}

#: Колонки исходной таблицы, без которых историю не собрать. Это поля карточки
#: лицензии, поэтому запрос должен идти с ``extended=True``.
REQUIRED_COLUMNS: Final[tuple[str, ...]] = (
    "license_number",
    "reg_date",
    "status",
    "authority_level",
    "registry_section",
    "mineral_group",
    "registry_type",
    "state",
    "name",
    "mineral_type",
    "owner_full",
    "coords",
    "prew_full",
    "forw_full",
    "ordered",
    "date_stop",
    "date_end",
    "asln_link",
)


class Extremes(NamedTuple):
    """Крайние точки участка: ``(широта, долгота)`` в десятичных градусах."""

    north: tuple[float, float]
    south: tuple[float, float]
    west: tuple[float, float]
    east: tuple[float, float]


#: Колонки крайних точек участка в порядке «север, юг, запад, восток».
POINT_FIELDS: Final[tuple[str, ...]] = tuple(
    f"{name}_{part}" for name in ("north", "south", "west", "east") for part in ("lat", "lon")
)

#: Колонки листа «Лицензии».
LICENSE_FIELDS: Final[tuple[str, ...]] = (
    "license_number",
    "vid_rabot",
    "vid_rabot_name",
    "reg_date",
    "year",
    "status",
    "status_detail",
    "authority_level",
    "registry_section",
    "mineral_group",
    "registry_type",
    "state",
    "site_name",
    "mineral_type",
    "owner",
    "inn",
    *POINT_FIELDS,
    "prev_license",
    "prev_date",
    "prev_owner",
    "next_license",
    "next_date",
    "last",
    "chain",
    "chain_step",
    "chain_length",
    "date_end",
    "date_stop",
    "asln_link",
)

#: Колонки листа «Цепочки» — по строке на историю одного участка.
CHAIN_FIELDS: Final[tuple[str, ...]] = (
    "chain",
    "site_name",
    "state",
    "mineral_type",
    "n_licenses",
    "first_date",
    "last_date",
    "last_license",
    "last_status",
    "owner",
    "licenses",
    "owners",
    *POINT_FIELDS,
)


def to_degrees(value: str) -> float:
    """Перевести «45°12'51.766» в десятичные градусы."""
    match = re.match(r"(?P<deg>-?\d+)°(?P<min>\d+)'(?P<sec>[\d.]+)", value)
    if match is None:
        raise ValueError(f"не координата: {value!r}")
    degrees = float(match["deg"])
    sign = -1.0 if degrees < 0 else 1.0
    return sign * (abs(degrees) + int(match["min"]) / 60 + float(match["sec"]) / 3600)


def extreme_points(coords: object) -> Extremes | None:
    """Крайние точки участка в десятичных градусах.

    Координаты приходят текстом с несколькими участками и десятками точек,
    поэтому перебираются все пары «широта долгота», и за один проход находятся
    самая северная (максимум широты), южная (минимум широты), западная
    (минимум долготы) и восточная (максимум долготы) точки. ``None`` — если
    координат нет или формат не распознан.
    """
    if not isinstance(coords, str) or not coords:
        return None

    points: list[tuple[float, float]] = []
    for match in POINT_PATTERN.finditer(coords):
        try:
            lat = to_degrees(match["lat"])
            lon = to_degrees(match["lon"])
        except ValueError:  # pragma: no cover - защита от нестандартных значений
            continue
        if match["ew"] in "В":  # западная долгота
            lon = -lon
        points.append((round(lat, 6), round(lon, 6)))
    if not points:
        return None
    return Extremes(
        north=max(points, key=lambda point: (point[0], point[1])),
        south=min(points, key=lambda point: (point[0], point[1])),
        west=min(points, key=lambda point: (point[1], point[0])),
        east=max(points, key=lambda point: (point[1], point[0])),
    )


def parse_related(text: object) -> tuple[str | None, pd.Timestamp | None]:
    """Номер связанной лицензии и дата из ``prew_full``/``forw_full``.

    Сервер отдаёт их HTML-ссылками, поэтому номер ищется по шаблону лицензии,
    а дата — по «от 19.06.2015».
    """
    if not isinstance(text, str) or not text:
        return None, None

    license_match = LICENSE_PATTERN.search(text)
    date_match = DATE_PATTERN.search(text)
    date: pd.Timestamp | None = None
    if date_match is not None:
        parsed = pd.to_datetime(date_match[1], format="%d.%m.%Y", errors="coerce")
        date = None if pd.isna(parsed) else parsed
    return (license_match[0] if license_match else None), date


def owner_parts(owner_full: object) -> tuple[str | None, str | None]:
    """Название владельца недр без ИНН/ОГРН и сам ИНН.

    ``ОБЩЕСТВО С ОГРАНИЧЕННОЙ ОТВЕТСТВЕННОСТЬЮ "ГАЗПРОМ ПХГ". ИНН: 5003065767``
    превращается в ``("ООО ГАЗПРОМ ПХГ", "5003065767")``.
    """
    if not isinstance(owner_full, str) or not owner_full.strip():
        return None, None

    inn_match = INN_PATTERN.search(owner_full) or INN_FALLBACK_PATTERN.search(owner_full)
    inn = inn_match[1] if inn_match else None

    name = QUOTES_PATTERN.sub("", INN_TAIL_PATTERN.sub("", owner_full))
    name = " ".join(name.split()).strip(" .,;").upper()
    for full_form, short_form in LEGAL_FORMS.items():
        name = name.replace(full_form, short_form)
    return (name or None), inn


def status_detail(ordered: object, date_stop: object) -> str | None:
    """Причина прекращения права пользования недрами.

    Берётся из ``ordered`` («Аннулирование», «Приостановление», «Ограничение»);
    если причина не указана, но есть дата прекращения — «Лицензия сдана»
    (как в старом ``transformer.py``).
    """
    if isinstance(ordered, str):
        match = STATUS_DETAIL_PATTERN.search(ordered)
        if match is not None:
            return match[1]
    if date_stop is not None and not pd.isna(date_stop):
        return "Лицензия сдана"
    return None


def prepare(page: pd.DataFrame) -> pd.DataFrame:
    """Добавить вычисляемые поля истории и убрать тяжёлые колонки.

    Вызывается для каждой страницы ответа: ``coords`` — самая объёмная колонка
    (в среднем ~1,7 тыс. символов на лицензию), поэтому сразу превращается
    в координаты крайних точек участка и дальше не хранится.
    """
    missing = [name for name in REQUIRED_COLUMNS if name not in page.columns]
    if missing:
        raise DataError("для истории нужны дополнительные колонки: " + ", ".join(missing))
    if page.empty:
        return pd.DataFrame(columns=list(LICENSE_FIELDS))

    extremes = page["coords"].map(extreme_points)
    point_columns = {
        f"{side}_{part}": [
            getattr(item, side)[index] if item is not None else None for item in extremes
        ]
        for side in ("north", "south", "west", "east")
        for index, part in ((0, "lat"), (1, "lon"))
    }
    prev = page["prew_full"].map(parse_related)
    following = page["forw_full"].map(parse_related)
    owners = page["owner_full"].map(owner_parts)
    #: Ссылка «предыдущая лицензия» на саму себя встречается в данных — это не связь.
    prev_numbers: list[str | None] = []
    prev_dates: list[pd.Timestamp | None] = []
    for own, (number, date) in zip(page["license_number"], prev, strict=True):
        number = None if number == own else number
        prev_numbers.append(number)
        prev_dates.append(date if number is not None else None)

    return pd.DataFrame(
        {
            "license_number": page["license_number"],
            **vid_rabot_columns(page["license_number"]),
            "reg_date": page["reg_date"],
            "year": page["reg_date"].dt.year.astype("int16"),
            "status": page["status"],
            "status_detail": [
                status_detail(ordered, stop)
                for ordered, stop in zip(page["ordered"], page["date_stop"], strict=True)
            ],
            "authority_level": page["authority_level"],
            "registry_section": page["registry_section"],
            "mineral_group": page["mineral_group"],
            "registry_type": page["registry_type"],
            "state": page["state"].str.strip(),
            "site_name": page["name"].str.strip(),
            "mineral_type": page["mineral_type"].str.strip(),
            "owner": [item[0] for item in owners],
            "inn": [item[1] for item in owners],
            **point_columns,
            "prev_license": prev_numbers,
            "prev_date": prev_dates,
            "next_license": [item[0] for item in following],
            "next_date": [item[1] for item in following],
            "last": [item[0] is None for item in following],
            "date_end": page["date_end"],
            "date_stop": page["date_stop"],
            "asln_link": page["asln_link"],
        }
    )


def _chain_root(license_number: str, prev_map: dict[str, str], cache: dict[str, str]) -> str:
    """Корневая лицензия цепочки: идём по «предыдущим», пока они есть."""
    path: list[str] = []
    seen: set[str] = set()
    node = license_number
    while True:
        if node in cache:
            root = cache[node]
            break
        path.append(node)
        seen.add(node)
        parent = prev_map.get(node)
        if parent is None:
            root = node
            break
        if parent in seen:  # данные зациклены — берём самый ранний номер
            log.warning("Цепочка лицензий зациклена: %s", " -> ".join([*path, parent]))
            root = min(seen)
            break
        node = parent
    for item in path:
        cache[item] = root
    return root


def link_chains(df: pd.DataFrame) -> pd.DataFrame:
    """Проставить цепочку, шаг в ней, длину цепочки и владельца предыдущей лицензии."""
    if df.empty:
        return df.reindex(columns=list(LICENSE_FIELDS))

    prev_map = {
        number: previous
        for number, previous in zip(df["license_number"], df["prev_license"], strict=True)
        if isinstance(previous, str) and previous and previous != number
    }
    cache: dict[str, str] = {}
    df["chain"] = [_chain_root(number, prev_map, cache) for number in df["license_number"]]

    ordered = df.drop_duplicates(subset="license_number", keep="first").sort_values(
        ["chain", "reg_date", "license_number"], kind="stable"
    )
    #: Шаг и длина считаются по уникальным номерам: один номер может встречаться
    #: в двух реестрах (БД и ТПИ) — это одна лицензия в двух записях.
    steps = ordered.groupby("chain", sort=False).cumcount() + 1
    step_by_license = pd.Series(steps.to_numpy(), index=ordered["license_number"].to_numpy())
    df["chain_step"] = df["license_number"].map(step_by_license).astype("Int32")
    df["chain_length"] = df["chain"].map(ordered["chain"].value_counts()).astype("Int32")

    owners = (
        df.drop_duplicates(subset="license_number", keep="first")
        .set_index("license_number")["owner"]
        .to_dict()
    )
    df["prev_owner"] = df["prev_license"].map(owners).astype("string")
    return df.loc[:, list(LICENSE_FIELDS)]


def _join_unique(values: pd.Series) -> str:
    """Уникальные непустые значения через ``; `` в порядке появления."""
    unique: list[str] = []
    for value in values:
        if isinstance(value, str) and value and value not in unique:
            unique.append(value)
    return "; ".join(unique)


def build_chains(df: pd.DataFrame) -> pd.DataFrame:
    """История по участкам: строка на цепочку переоформлений.

    Повторяющиеся номера (одна лицензия в двух реестрах) считаются один раз:
    в листе «Лицензии» остаются обе записи, а в истории участка — одна лицензия.
    """
    if df.empty:
        return pd.DataFrame(columns=list(CHAIN_FIELDS))

    unique = df.drop_duplicates(subset="license_number", keep="first")
    grouped = unique.sort_values(["chain", "chain_step"], kind="stable").groupby("chain", sort=True)
    chains = pd.DataFrame(
        {
            "chain": grouped["chain"].first(),
            "site_name": grouped["site_name"].first(),
            "state": grouped["state"].first(),
            "mineral_type": grouped["mineral_type"].first(),
            "n_licenses": grouped.size().astype("int32"),
            "first_date": grouped["reg_date"].min(),
            "last_date": grouped["reg_date"].max(),
            "last_license": grouped["license_number"].last(),
            "last_status": grouped["status"].last(),
            "owner": grouped["owner"].last(),
            "licenses": grouped["license_number"].agg("; ".join),
            "owners": grouped["owner"].agg(_join_unique),
            **{field: grouped[field].first() for field in POINT_FIELDS},
        }
    )
    return chains.reset_index(drop=True).loc[:, list(CHAIN_FIELDS)]


def build_history(pages: Iterable[pd.DataFrame]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Собрать листы «Лицензии» и «Цепочки» из страниц ответа API.

    :param pages: итератор DataFrame из :func:`geolfond.transform.transform`;
        страницы обрабатываются по одной, поэтому память не растёт на весь ответ.
    """
    prepared: list[pd.DataFrame] = []
    for page in pages:
        if page.empty:
            continue
        prepared.append(prepare(page))

    if not prepared:
        log.warning("Нет данных для истории лицензирования")
        licenses = pd.DataFrame(columns=list(LICENSE_FIELDS))
        return licenses, pd.DataFrame(columns=list(CHAIN_FIELDS))

    licenses = pd.concat(prepared, ignore_index=True)
    repeated = int(licenses["license_number"].duplicated().sum())
    if repeated:
        log.warning(
            "Номеров лицензий с повторами: %d строк — это разные записи реестра, "
            "все строки сохранены",
            repeated,
        )

    licenses = link_chains(licenses.reset_index(drop=True))
    chains = build_chains(licenses)
    log.info("История: %d лицензий, %d цепочек переоформлений", len(licenses), len(chains))
    return licenses, chains


def summarize(licenses: pd.DataFrame, chains: pd.DataFrame) -> pd.DataFrame:
    """Короткая сводка для листа «Сводка»."""
    rows: list[tuple[str, object]] = [
        ("Всего лицензий", len(licenses)),
        ("Уникальных номеров лицензий", int(licenses["license_number"].nunique())),
        ("Цепочек переоформлений", len(chains)),
        ("Лицензий с предыдущей", int(licenses["prev_license"].notna().sum())),
        ("Лицензий с последующей", int(licenses["next_license"].notna().sum())),
        ("Лицензий с координатами", int(licenses["north_lat"].notna().sum())),
    ]
    if not chains.empty:
        longest = chains.loc[chains["n_licenses"].idxmax()]
        rows.append(
            ("Самая длинная цепочка", f"{longest['chain']}: {longest['n_licenses']} лицензий")
        )
    for status, count in licenses["status"].value_counts().items():
        rows.append((f"Статус: {status}", int(count)))
    for level, count in licenses["authority_level"].value_counts().items():
        rows.append((f"Уровень полномочий: {level}", int(count)))
    return pd.DataFrame(rows, columns=("показатель", "значение"))
