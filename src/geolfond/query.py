"""Описание запроса к публичному BI API Роснедр (реестр лицензий АСЛН).

Payload собран из запроса дашборда
``https://bi.rfgf.ru/viewer/public?dashboardGuid=80c8b717806e4546a6c5414d04751efc``
(виджет ``R_asln_count_VO_VIS_LC_CAT``).

Особенности сервера, проверенные на живом API:

* поля ``type``/``kind``/``guid`` у каждой колонки обязательны — без них HTTP 500;
* ``lazyLoadOptions`` обязателен, иначе HTTP 500;
* ``limit`` должен быть >= 1, иначе ``hasError`` в теле ответа при HTTP 200;
* фильтры задаются списком групп: элементы внутри группы складываются по «И»;
* без фильтров дашборд отдаёт ~288 тыс. строк, с фильтрами по умолчанию — ~24,8 тыс.;
* ``EXTENDED_COLUMNS`` — поля карточки лицензии с сайта Роснедр; их ``attributeId``
  найдены по справочнику ``GetOlapStructure+Query`` (см. ``docs/asln_query.md``);
* ``dashboard_payload`` — запрос ``GetDashboardAggregateRoot+Query``: отдаёт листы,
  виджеты и настоящие ``guid`` колонок (``geolfond guids``), так что константы
  ``DASHBOARD_GUID``/``WIDGET_GUID`` можно не выковыривать из DevTools.

Модуль не хранит изменяемое состояние: каждый вызов :func:`build_payload`
создаёт новый словарь, поэтому мутация результата безопасна.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

API_URL: Final = "https://bi.rfgf.ru/corelogic/api/query"
VIEWER_URL: Final = "https://bi.rfgf.ru/viewer/public"
DIMENSION_ID: Final = "Litsenziya_ASLN_s_ID"
MEASURE_GROUP_ID: Final = "R_asln_count_VO_VIS_LC_CAT"
DASHBOARD_GUID: Final = "80c8b717806e4546a6c5414d04751efc"
WIDGET_GUID: Final = "e804987bdc12451ba45d23f3edd8808c"
SHEET_GUID: Final = "7226d892ec1f4c2ab6b1b9c5d52ac009"

#: Заголовки, которые дашборд отправляет вместе с payload.
#: ``authorization: Bearer NoAuth`` обязателен: без него сервер отвечает HTTP 500
#: «Должен быть указан bearer token».
HEADERS: Final[dict[str, str]] = {
    "accept": "application/json, text/javascript, */*; q=0.01",
    "accept-language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    "authorization": "Bearer NoAuth",
    "content-type": "application/json",
    "origin": "https://bi.rfgf.ru",
    "x-requested-with": "XMLHttpRequest",
}

USER_AGENT: Final = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)

#: Заголовки для режима без имперсонации (``impersonate = ""``): curl не подставляет
#: отпечаток браузера сам, поэтому ``user-agent`` и ``sec-fetch-*`` задаём вручную.
NO_IMPERSONATE_HEADERS: Final[dict[str, str]] = {
    "user-agent": USER_AGENT,
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
}


def viewer_url(dashboard_guid: str = DASHBOARD_GUID) -> str:
    """Ссылка на публичный дашборд — она же уходит в ``referer`` запроса."""
    return f"{VIEWER_URL}?dashboardGuid={dashboard_guid}&showNav=false&fit=true"


def dashboard_payload(dashboard_guid: str = DASHBOARD_GUID) -> dict[str, Any]:
    """Тело запроса структуры дашборда: листы, виджеты и настоящие guid-ы колонок."""
    return {"QueryType": "GetDashboardAggregateRoot+Query", "DashboardGuid": dashboard_guid}



@dataclass(frozen=True, slots=True)
class Column:
    """Колонка ответа API."""

    attribute: str  #: attributeId в запросе
    guid: str  #: служебный guid колонки виджета (обязателен для сервера)
    title: str  #: название колонки в ответе (``result.data.cols``)
    field: str  #: имя поля в итоговом DataFrame


COLUMNS: Final[tuple[Column, ...]] = (
    Column(
        "date_reg_start",
        "2c585333c43e47d3aa816a736070d975",
        "Дата регистрации лицензии",
        "reg_date",
    ),
    Column(
        "terr_authority",
        "8b831b9685a948cc9c1872b2690be593",
        "Уровень полномочий",
        "authority_level",
    ),
    Column(
        "lc_number_full",
        "edadb0a846e6482a821279113842c43b",
        "Лицензия",
        "license_number",
    ),
    Column(
        "lic_link",
        "9d8dee09a1ec4c9299f980432fe685a8",
        "Ссылка в АСЛН",
        "asln_link",
    ),
    Column(
        "lc_time_status",
        "8fa0ed50e0b84cfc8d2f99ce6691021d",
        "Статус лицензии",
        "status",
    ),
    Column(
        "lic_lc_cat_type_abr",
        "dd0dbad6d986429596ca5241b12ba728",
        "Разделы реестра лицензий",
        "registry_section",
    ),
    Column(
        "lic_lc_cat_type_abr_Podgrupp",
        "232c923c96b24af69d383dcb4e32d49d",
        "Подгруппа полезных ископаемых",
        "mineral_group",
    ),
    Column(
        "Tip_reestra",
        "12bb557317cf4de7ba976401998257d2",
        "Тип реестра",
        "registry_type",
    ),
)

#: Индекс колонки «Лицензия» в :data:`COLUMNS`. Сортировка по номеру лицензии
#: даёт стабильные страницы (проверено на 288 151 строке: 12 страниц без
#: перекрытий и пропусков), а по неуникальному ``Tip_reestra`` страницы съезжают
#: (см. ``docs/asln_query.md``).
LICENSE_SORT_COLUMN: Final = next(
    index for index, column in enumerate(COLUMNS) if column.field == "license_number"
)

#: Дополнительные колонки реестра — те же поля, что на сайте
#: https://rosnedra.gov.ru/ (карточка лицензии) и в старом дашборде
#: измерения ``R_litsenziya``. Имена полей взяты из ``cols.py``; исключения —
#: ``mineral_type`` (детальный вид ПИ) и ``area_status`` (в ``cols.py`` это
#: ``status``, но имя занято статусом лицензии).
#:
#: ``guid`` сервер не проверяет: это идентификатор колонки виджета, поэтому
#: здесь он вычислен как md5 от ``attributeId`` (уникален и воспроизводим).
#:
#: Часть полей пуста в зависимости от статуса лицензии: ``forw_full``
#: заполняется только у переоформленных, ``date_stop``/``ordered`` — у
#: аннулированных, ``stop_end_conditions`` — у приостановленных.
EXTENDED_COLUMNS: Final[tuple[Column, ...]] = (
    Column("pi", "72ab8af56bddab33b269c5964b26620a", "ПИ", "mineral_type"),
    Column("region_name_sf", "efab1f9c3ba70068fbe8f2904e740785", "Субъект РФ", "state"),
    Column(
        "Naimenovanie_uchastka_nedr_predo",
        "aba3a018cb52b3aa4c0943490ab911e1",
        "Наименование участка недр, предоставленного в пользование по лицензии,"
        " кадастровый номер месторождения или проявления полезных ископаемых в ГКМ",
        "name",
    ),
    Column(
        "lic_company_name_inn",
        "95652ae1bab6b852da1699df16bbf256",
        "Пользователь недр, ИНН и ОГРН",
        "owner_full",
    ),
    Column("koord", "d0614b31744fc9e5e5be919ff3087031", "Координаты", "coords"),
    Column(
        "Svedeniya_o_pereoformlenii_litse",
        "fdd188d2ba701845c5d8290bf805c936",
        "Сведения о переоформлении лицензии на пользование недрами",
        "forw_full",
    ),
    Column(
        "PrevLicenzList_Links",
        "c6f6e3ad18e38793315bd7af25957acf",
        "Предыдущие лицензии АСЛН",
        "prew_full",
    ),
    Column(
        "Rekviziti_dokumenta_na_osnovanii",
        "2577eb7cc69ead603e06aeeb437cbb05",
        "Реквизиты документа, на основании которого выдана лицензия на пользование недрами",
        "doc_details",
    ),
    Column(
        "lic_department",
        "05045e0e19c55f20a319d28314deae78",
        "Уполномоченный орган власти",
        "agency",
    ),
    Column(
        "area_nedr_category",
        "4dcd7eb2b5bdfa0d8951e3be076cdcc0",
        "Категория участка недр",
        "area_status",
    ),
    Column(
        "lic_purpose",
        "1fd53f96e92ba68f05c5541f2cf29ef4",
        "Целевое назначение работ",
        "purpose",
    ),
    Column(
        "Nalichie_polnogo_elektronnogo_ob",
        "aa77e3c9ffab20374170223cdde15584",
        "Наличие полного электронного образа",
        "image",
    ),
    Column(
        "rcart_link",
        "1a0b7858f3b35328c25a7c7d283aaedd",
        "Ссылка на карточку лицензии",
        "link",
    ),
    Column(
        "Svedeniya_o_vnesenii_izmenenii_i",
        "321b36b6c96d0ecd57d27e31f309fc91",
        "Сведения о внесении изменений и дополнений в лицензию на пользование недрами,"
        " сведения о наличии их электронных образов",
        "changes",
    ),
    Column(
        "Rekviziti_prikaza_o_prekrascheni",
        "8e29928bc576457a24f7708ade07f0a9",
        "Сведения о прекращении, приостановлении и ограничении права пользования недрами",
        "ordered",
    ),
    Column(
        "annul_date",
        "2a65427b174b5f80c36a9db729afb83c",
        "Дата аннулирования лицензии",
        "date_stop",
    ),
    Column(
        "date_reg_end",
        "b7ecd4ab592f4721aa21c7dab3c52b12",
        "Дата окончания действия лицензии",
        "date_end",
    ),
    Column(
        "Srok_i_usloviya_priostanovleniya",
        "b0137887868dc299a24cafbd198c9237",
        "Срок и условия приостановления или ограничения права пользования недрами",
        "stop_end_conditions",
    ),
)

#: Полный набор колонок: базовые + дополнительные.
ALL_COLUMNS: Final[tuple[Column, ...]] = COLUMNS + EXTENDED_COLUMNS

#: Название колонки в ответе -> имя поля в DataFrame.
TITLE_TO_FIELD: Final[dict[str, str]] = {
    column.title: column.field for column in ALL_COLUMNS
}

#: Значения фильтров по умолчанию — те, что использует дашборд Роснедр.
DEFAULT_AUTHORITY_LEVELS: Final[tuple[str, ...]] = (
    "Территориальный",
    "Федеральный",
    "Роснедра",
    "Территориальный орган Роснедр",
)
DEFAULT_STATUSES: Final[tuple[str, ...]] = ("Действует", "Просрочена")

#: Атрибут запроса -> допустимые значения (по данным выгрузки от 2026-11-27).
FILTER_ATTRIBUTES: Final[dict[str, str]] = {
    "authority_level": "terr_authority",
    "status": "lc_time_status",
    "registry_section": "lic_lc_cat_type_abr",
    "mineral_group": "lic_lc_cat_type_abr_Podgrupp",
    "registry_type": "Tip_reestra",
}

#: Фактические значения в данных (проверено 2026-11-27). В фильтре дашборда для
#: ``terr_authority`` остались устаревшие «Территориальный»/«Федеральный» — они
#: уже ничего не отсекают, но сохранены для совместимости. Реальные уровни:
#: «Роснедра», «Территориальный орган Роснедр», «Орган власти субъекта РФ».
KNOWN_VALUES: Final[dict[str, tuple[str, ...]]] = {
    "authority_level": (
        "Роснедра",
        "Территориальный орган Роснедр",
        "Орган власти субъекта РФ",
        "Территориальный",
        "Федеральный",
    ),
    "status": ("Действует", "Просрочена", "Аннулирована"),
    "registry_section": ("УВС", "ТПИ", "ПВ", "Прочие"),
    "mineral_group": (
        "Углеводородное сырье",
        "Благородные металлы",
        "Твердые полезные ископаемые (другое)",
        "Питьевые и технические подземные воды",
        "Минеральные подземные воды",
        "Уголь",
        "Драгоценные камни",
        "Подземные воды (другое)",
        "Прочие",
    ),
    "registry_type": ("УВС", "ТПИ", "ПТВ", "МинПВ", "БД", "ЛГ", "ТЭ", "ПромПВ"),
}


@dataclass(frozen=True, slots=True)
class Filters:
    """Серверные фильтры выборки.

    Пустой кортеж означает «не фильтровать по этому атрибуту».
    По умолчанию повторяются фильтры дашборда: 4 уровня полномочий и 2 статуса.
    """

    authority_level: tuple[str, ...] = DEFAULT_AUTHORITY_LEVELS
    status: tuple[str, ...] = DEFAULT_STATUSES
    registry_section: tuple[str, ...] = ()
    mineral_group: tuple[str, ...] = ()
    registry_type: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name, values in self.items():
            unknown = sorted(set(values) - set(KNOWN_VALUES[name]))
            if unknown:
                raise ValueError(
                    f"неизвестные значения фильтра {name}: {', '.join(unknown)}; "
                    f"допустимо: {', '.join(KNOWN_VALUES[name])}"
                )

    def items(self) -> tuple[tuple[str, tuple[str, ...]], ...]:
        """Пары «атрибут — значения» в порядке отправки на сервер."""
        return tuple(
            (name, getattr(self, name)) for name in FILTER_ATTRIBUTES if getattr(self, name)
        )


def _dimension_id() -> dict[str, str]:
    return {"type": "DimensionIdDto", "kind": "DimensionIdDto", "value": DIMENSION_ID}


def _column_payload(column: Column) -> dict[str, Any]:
    return {
        "type": "RawOlapDimensionAttributeColumnDto",
        "kind": "RawOlapDimensionAttributeColumnDto",
        "guid": column.guid,
        "dimensionId": _dimension_id(),
        "attributeId": column.attribute,
    }


def _filter_payload(attribute: str, values: tuple[str, ...]) -> dict[str, Any]:
    return {
        "selectedFilterValues": list(values),
        "attributeId": attribute,
        "dimensionOrDimensionRoleId": _dimension_id(),
        "useExcluding": False,
    }


def build_payload(
    *,
    limit: int,
    offset: int = 0,
    filters: Filters | None = None,
    sort_column: int | None = None,
    sort_order: int = 0,
    extended: bool = False,
) -> dict[str, Any]:
    """Собрать тело POST-запроса к ``/corelogic/api/query``.

    :param limit: сколько строк запросить (>= 1).
    :param offset: смещение выборки (>= 0).
    :param filters: серверные фильтры; ``None`` — фильтры дашборда по умолчанию.
    :param sort_column: индекс колонки сортировки; по умолчанию последняя базовая
        колонка (``Tip_reestra``) — как в исходном запросе дашборда.
    :param sort_order: 0 — по возрастанию, 1 — по убыванию.
    :param extended: добавить колонки реестра с сайта Роснедр
        (:data:`EXTENDED_COLUMNS`). Сортировка остаётся по базовой колонке.
    """
    if limit < 1:
        raise ValueError("limit должен быть >= 1: сервер отвечает ошибкой на limit=0")
    if offset < 0:
        raise ValueError("offset должен быть >= 0")
    if sort_order not in (0, 1):
        raise ValueError("sort_order должен быть 0 (по возрастанию) или 1 (по убыванию)")

    actual_filters = filters if filters is not None else Filters()
    filter_items = [
        _filter_payload(FILTER_ATTRIBUTES[name], values) for name, values in actual_filters.items()
    ]
    columns = COLUMNS + EXTENDED_COLUMNS if extended else COLUMNS

    return {
        "QueryType": "GetRawOlapData+Query",
        "RawOlapSettings": {
            "databaseId": "Main",
            "measureGroup": {
                "columns": [_column_payload(column) for column in columns],
                "filters": [filter_items] if filter_items else [],
                "times": [],
                "id": MEASURE_GROUP_ID,
            },
            "lazyLoadOptions": {
                "columnSorts": [
                    {
                        "columnindex": len(COLUMNS) - 1 if sort_column is None else sort_column,
                        "order": sort_order,
                    }
                ],
                "offset": offset,
                "limit": limit,
            },
        },
        "CalculationQueries": [],
        "AdditionalLogs": {
            "widgetGuid": WIDGET_GUID,
            "dashboardGuid": DASHBOARD_GUID,
            "sheetGuid": SHEET_GUID,
        },
        "WidgetGuid": WIDGET_GUID,
    }


