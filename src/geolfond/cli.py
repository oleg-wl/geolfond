"""Командный интерфейс geolfond."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import click

from . import __version__
from .api import DEFAULT_PAGE_SIZE, AslnClient, parse_table
from .cache import RawCache, clear_datasets, describe_request, list_datasets
from .config import DEFAULT_CONFIG_PATH, Settings, load_settings, write_default_config
from .errors import GeolfondError
from .history import build_history, summarize
from .logging_setup import setup_logging
from .query import (
    API_URL,
    COLUMNS,
    DASHBOARD_GUID,
    EXTENDED_COLUMNS,
    KNOWN_VALUES,
    LICENSE_SORT_COLUMN,
    TITLE_TO_FIELD,
    WIDGET_GUID,
    Filters,
    build_payload,
)
from .save import (
    DEFAULT_HISTORY_NAME,
    LATEST_WORKBOOK_NAME,
    SUPPORTED_FORMATS,
    save,
    save_workbook,
)
from .structure import check_dashboard, parse_dashboard
from .transform import transform, validate

log = logging.getLogger(__name__)

RAW_RESPONSE_NAME = "asln_debug_response.json"
DASHBOARD_RESPONSE_NAME = "asln_dashboard.json"



def _config_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--config",
        "config_path",
        type=click.Path(path_type=Path, dir_okay=False),
        default=DEFAULT_CONFIG_PATH,
        show_default=True,
        help="Файл конфигурации TOML.",
    )(func)


def _out_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--out",
        "out_dir",
        type=click.Path(path_type=Path, file_okay=False),
        default=None,
        help="Каталог сохранения (переопределяет output_dir из конфига).",
    )(func)


def _columns_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--columns",
        "columns",
        type=click.Choice(("basic", "extended")),
        default="extended",
        show_default=True,
        help=(
            "Набор колонок: basic — 8 колонок дашборда, "
            "extended — плюс поля карточки лицензии с сайта Роснедр."
        ),
    )(func)


def _impersonate_option(func: Callable[..., Any]) -> Callable[..., Any]:
    return click.option(
        "--impersonate",
        "impersonate",
        default=None,
        metavar="ПРОФИЛЬ",
        help=(
            'Профиль браузера для маскировки запросов: "chrome", "firefox", "safari"; '
            'пустая строка — без маскировки. По умолчанию — из конфига.'
        ),
    )(func)


def _cache_options(func: Callable[..., Any]) -> Callable[..., Any]:
    decorators = (
        click.option(
            "--cache-dir",
            "cache_dir",
            type=click.Path(path_type=Path, file_okay=False),
            default=None,
            metavar="КАТАЛОГ",
            help="Каталог кеша сырых ответов (по умолчанию — cache_dir из конфига).",
        ),
        click.option(
            "--no-cache",
            "no_cache",
            is_flag=True,
            help="Не читать и не писать кеш сырых ответов.",
        ),
        click.option(
            "--refresh",
            "refresh",
            is_flag=True,
            help="Игнорировать готовые страницы кеша и скачать их заново.",
        ),
        click.option(
            "--offline",
            "offline",
            is_flag=True,
            help="Собирать результат только из кеша, без запросов к API.",
        ),
    )
    for decorator in reversed(decorators):
        func = decorator(func)
    return func


def _filter_options(func: Callable[..., Any]) -> Callable[..., Any]:
    decorators = (
        click.option(
            "--authority",
            "authority",
            multiple=True,
            type=click.Choice(KNOWN_VALUES["authority_level"]),
            help="Уровень полномочий (можно несколько).",
        ),
        click.option(
            "--status",
            "status",
            multiple=True,
            type=click.Choice(KNOWN_VALUES["status"]),
            help="Статус лицензии (можно несколько).",
        ),
        click.option(
            "--section",
            "section",
            multiple=True,
            type=click.Choice(KNOWN_VALUES["registry_section"]),
            help="Раздел реестра лицензий (можно несколько).",
        ),
        click.option(
            "--group",
            "group",
            multiple=True,
            type=click.Choice(KNOWN_VALUES["mineral_group"]),
            help="Подгруппа полезных ископаемых (можно несколько).",
        ),
        click.option(
            "--registry-type",
            "registry_type",
            multiple=True,
            type=click.Choice(KNOWN_VALUES["registry_type"]),
            help="Тип реестра (можно несколько).",
        ),
    )
    for decorator in reversed(decorators):
        func = decorator(func)
    return func


def _make_filters(
    authority: Sequence[str],
    status: Sequence[str],
    section: Sequence[str],
    group: Sequence[str],
    registry_type: Sequence[str],
) -> Filters:
    """Собрать фильтры; не заданные в CLI атрибуты берутся из фильтров дашборда."""
    defaults = Filters()
    return Filters(
        authority_level=tuple(authority) or defaults.authority_level,
        status=tuple(status) or defaults.status,
        registry_section=tuple(section),
        mineral_group=tuple(group),
        registry_type=tuple(registry_type),
    )


def _make_client(settings: Settings, impersonate: str | None = None) -> AslnClient:
    """Клиент API; ``--impersonate`` из CLI важнее значения из конфига."""
    profile = settings.impersonate if impersonate is None else (impersonate.strip() or None)
    return AslnClient(
        timeout=settings.timeout,
        retries=settings.retries,
        verify=settings.verify_ssl,
        proxy=settings.proxy,
        impersonate=profile,
    )


def _make_cache(
    settings: Settings,
    cache_dir: Path | None,
    *,
    filters: Filters | None = None,
    extended: bool = False,
    sort_column: int | None = None,
    page_size: int | None = None,
) -> RawCache:
    """Кеш сырых ответов под конкретный запрос к API."""
    return RawCache.for_request(
        cache_dir or settings.cache_dir,
        filters=filters,
        extended=extended,
        sort_column=sort_column,
        page_size=page_size,
    )


def _human_size(size: int) -> str:
    """Размер в удобных единицах: ``1,2 ГБ``, ``97 МБ``, ``512 КБ``."""
    value = float(size)
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if value < 1024 or unit == "ГБ":
            number = f"{value:.0f}" if unit == "Б" else f"{value:.1f}".replace(".", ",")
            return f"{number} {unit}"
        value /= 1024
    return f"{size} Б"


#: Сколько символов значения показывать в ``geolfond debug``.
PREVIEW_LIMIT = 120


def _preview(value: object) -> str:
    """Короткое представление значения для консоли."""
    if value is None:
        return "—"
    text = " ".join(str(value).split())
    return text if len(text) <= PREVIEW_LIMIT else text[: PREVIEW_LIMIT - 1] + "…"


@click.group()
@click.option("--debug", is_flag=True, help="Подробный вывод (уровень DEBUG).")
@click.version_option(__version__, prog_name="geolfond")
def cli(debug: bool) -> None:
    """Выгрузка реестра лицензий на пользование недрами (АСЛН, Роснедра)."""
    setup_logging(debug)


@cli.command()
@click.option("--force", is_flag=True, help="Перезаписать существующий config.toml.")
def init(force: bool) -> None:
    """Создать config.toml и каталог для выгрузок."""
    try:
        path = write_default_config(force=force)
        settings = load_settings(path)
        settings.output_dir.mkdir(parents=True, exist_ok=True)
    except (GeolfondError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc

    click.echo(f"Конфигурация: {path.resolve()}")
    click.echo(f"Каталог выгрузок: {settings.output_dir.resolve()}")
    click.echo(f"Каталог кеша: {settings.cache_dir.resolve()}")


@cli.command()
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=None,
    help="Скачать только N строк (проверочный запуск без полной выгрузки).",
)
@click.option(
    "--format",
    "formats",
    multiple=True,
    type=click.Choice(SUPPORTED_FORMATS),
    help="Формат сохранения (можно несколько); по умолчанию — из конфига.",
)
@_config_option
@_out_option
@_columns_option
@_impersonate_option
@_cache_options
@_filter_options
def download(
    config_path: Path,
    out_dir: Path | None,
    columns: str,
    impersonate: str | None,
    cache_dir: Path | None,
    no_cache: bool,
    refresh: bool,
    offline: bool,
    formats: tuple[str, ...],
    limit: int | None,
    authority: Sequence[str],
    status: Sequence[str],
    section: Sequence[str],
    group: Sequence[str],
    registry_type: Sequence[str],
) -> None:
    """Скачать реестр АСЛН и сохранить в файл."""
    extended = columns == "extended"
    if offline and (limit is not None or no_cache):
        raise click.UsageError("--offline несовместим с --limit и --no-cache")
    cache: RawCache | None = None
    try:
        settings = load_settings(config_path)
        filters = _make_filters(authority, status, section, group, registry_type)
        if limit is None and not no_cache:
            cache = _make_cache(settings, cache_dir, filters=filters, extended=extended)
        with _make_client(settings, impersonate) as client:
            table = (
                client.fetch(limit=limit, filters=filters, extended=extended)
                if limit is not None
                else client.fetch_all(
                    filters,
                    extended=extended,
                    cache=cache,
                    refresh=refresh,
                    offline=offline,
                )
            )
        df = transform(table)
        for problem in validate(df):
            log.warning("Проверка данных: %s", problem)
        paths = save(
            df,
            out_dir=out_dir or settings.output_dir,
            formats=formats or settings.formats,
        )
    except GeolfondError as exc:
        raise click.ClickException(str(exc)) from exc

    click.echo(f"Готово: {len(df)} строк")
    for path in paths:
        click.echo(f"  {path}")
    if cache is not None and cache.path.is_dir():
        click.echo(f"  кеш сырых данных: {cache.path}")


def _build_history_book(
    settings: Settings,
    *,
    impersonate: str | None,
    cache_dir: Path | None,
    page_size: int,
    limit: int | None,
    refresh: bool,
    offline: bool,
    no_cache: bool,
    out_dir: Path | None,
    name: str,
    dated: bool,
) -> tuple[Path, int, int, RawCache | None]:
    """Скачать реестр (или взять страницы из кеша) и записать книгу истории.

    Возвращает путь книги, число лицензий, число цепочек и набор кеша.
    """
    filters = Filters(authority_level=(), status=())
    cache: RawCache | None = None
    if limit is None and not no_cache:
        cache = _make_cache(
            settings,
            cache_dir,
            filters=filters,
            extended=True,
            sort_column=LICENSE_SORT_COLUMN,
            page_size=page_size,
        )
    with _make_client(settings, impersonate) as client:
        if limit is not None:
            tables = [client.fetch(limit=limit, filters=filters, extended=True)]
        else:
            tables = client.iter_pages(
                filters,
                extended=True,
                page_size=page_size,
                cache=cache,
                refresh=refresh,
                offline=offline,
            )
        licenses, chains = build_history(transform(table) for table in tables)
    summary = summarize(licenses, chains)
    path = save_workbook(
        (("Лицензии", licenses), ("Цепочки", chains), ("Сводка", summary)),
        out_dir=out_dir or settings.output_dir,
        name=name,
        dated=dated,
    )
    return path, len(licenses), len(chains), cache


def _report_book(path: Path, licenses: int, chains: int, cache: RawCache | None) -> None:
    """Итог сборки книги: строки, путь к файлу и каталог кеша."""
    click.echo(f"Готово: {licenses} лицензий, {chains} цепочек")
    click.echo(f"  {path}")
    if cache is not None and cache.path.is_dir():
        click.echo(f"  кеш сырых данных: {cache.path}")


@cli.command()
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=None,
    help="Скачать только N строк (проверочный запуск без полной выгрузки).",
)
@click.option(
    "--page-size",
    type=click.IntRange(min=100),
    default=DEFAULT_PAGE_SIZE,
    show_default=True,
    help="Сколько строк запрашивать за раз при полной выгрузке.",
)
@_config_option
@_out_option
@_impersonate_option
@_cache_options
def history(
    config_path: Path,
    out_dir: Path | None,
    impersonate: str | None,
    cache_dir: Path | None,
    no_cache: bool,
    refresh: bool,
    offline: bool,
    limit: int | None,
    page_size: int,
) -> None:
    """История лицензирования: все лицензии, крайние точки участка и цепочки.

    В отличие от download берутся все строки реестра — без фильтров дашборда
    (все уровни полномочий и все статусы, включая аннулированные). Результат —
    книга Excel с листами «Лицензии», «Цепочки» и «Сводка».

    Крайние точки участка — самая северная, южная, западная и восточная —
    вычисляются по координатам из карточки лицензии, а вид работ (vid_rabot)
    берётся из последней буквы номера лицензии.

    Скачанные страницы сохраняются в кеш (cache_dir в конфиге), поэтому
    повторная сборка книги идёт без обращений к API; --offline собирает
    книгу только из кеша.
    """
    if offline and (limit is not None or no_cache):
        raise click.UsageError("--offline несовместим с --limit и --no-cache")
    try:
        settings = load_settings(config_path)
        path, licenses, chains, cache = _build_history_book(
            settings,
            impersonate=impersonate,
            cache_dir=cache_dir,
            page_size=page_size,
            limit=limit,
            refresh=refresh,
            offline=offline,
            no_cache=no_cache,
            out_dir=out_dir,
            name=DEFAULT_HISTORY_NAME,
            dated=True,
        )
    except GeolfondError as exc:
        raise click.ClickException(str(exc)) from exc

    _report_book(path, licenses, chains, cache)


@cli.command()
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=None,
    help="Скачать только N строк (проверка без полной выгрузки).",
)
@click.option(
    "--page-size",
    type=click.IntRange(min=100),
    default=DEFAULT_PAGE_SIZE,
    show_default=True,
    help="Сколько строк запрашивать за раз при полной выгрузке.",
)
@_config_option
@_out_option
@_impersonate_option
@_cache_options
def update(
    config_path: Path,
    out_dir: Path | None,
    impersonate: str | None,
    cache_dir: Path | None,
    no_cache: bool,
    refresh: bool,
    offline: bool,
    limit: int | None,
    page_size: int,
) -> None:
    """Обновить полную выгрузку: rgrf_asln_latest.xlsx под постоянным именем.

    Скачивает весь реестр (288 151 строка, без фильтров дашборда), строит книгу
    «Лицензии» / «Цепочки» / «Сводка» и записывает её в rgrf_asln_latest.xlsx.
    Имя и путь не меняются от запуска к запуску, поэтому на файл можно настроить
    внешний источник — Power Query, Power BI или чтение из Python, — и он будет
    видеть свежие данные после каждой команды geolfond update (псевдоним:
    geolfond up).

    Страницы кеша перечитываются с сервера (кеш нужен, чтобы докачать
    прерванную выгрузку). Книга подменяется атомарно: пока новая версия не
    дописана, на месте остаётся прежняя, так что читатель не увидит обрывок.

    --offline собирает книгу из кеша, не обращаясь к API.
    """
    if offline and (limit is not None or no_cache):
        raise click.UsageError("--offline несовместим с --limit и --no-cache")
    try:
        settings = load_settings(config_path)
        path, licenses, chains, cache = _build_history_book(
            settings,
            impersonate=impersonate,
            cache_dir=cache_dir,
            page_size=page_size,
            limit=limit,
            # update — это обновление: кеш перечитывается, если не запрошена
            # сборка из кеша (--offline).
            refresh=refresh or not offline,
            offline=offline,
            no_cache=no_cache,
            out_dir=out_dir,
            name=LATEST_WORKBOOK_NAME,
            dated=False,
        )
    except GeolfondError as exc:
        raise click.ClickException(str(exc)) from exc

    _report_book(path, licenses, chains, cache)


#: Короткий псевдоним: ``geolfond up`` — то же, что ``geolfond update``.
cli.add_command(update, name="up")


@cli.command()
@click.option(
    "--dir",
    "cache_dir",
    type=click.Path(path_type=Path, file_okay=False),
    default=None,
    metavar="КАТАЛОГ",
    help="Каталог кеша (по умолчанию — cache_dir из конфига).",
)
@click.option(
    "--clear",
    "clear",
    is_flag=True,
    help="Удалить наборы кеша: все или один — вместе с --name.",
)
@click.option(
    "--name",
    "name",
    default=None,
    metavar="НАБОР",
    help="Имя набора кеша из списка — что удалить по --clear.",
)
@_config_option
def cache(config_path: Path, cache_dir: Path | None, clear: bool, name: str | None) -> None:
    """Показать или очистить кеш сырых ответов API."""
    if name is not None and not clear:
        raise click.UsageError("--name используется только вместе с --clear")
    try:
        settings = load_settings(config_path)
        root = cache_dir or settings.cache_dir
        removed = clear_datasets(root, name=name) if clear else []
        infos = list_datasets(root)
    except GeolfondError as exc:
        raise click.ClickException(str(exc)) from exc

    if clear:
        click.echo(f"Удалено наборов: {len(removed)}" if removed else "Удалять нечего")
    if not infos:
        click.echo(f"Кеш пуст: {root.resolve()}")
        return
    click.echo(f"Кеш: {root.resolve()}")
    for info in infos:
        total = "?" if info.total is None else str(info.total)
        click.echo(f"  {info.path.name}")
        click.echo(f"    {describe_request(info.request)}")
        click.echo(
            f"    строк: {info.rows} из {total}, страниц: {info.pages}, "
            f"размер: {_human_size(info.bytes)}"
        )
        click.echo(f"    обновлён: {info.updated_at or '—'}")


@cli.command()
@click.option(
    "--limit",
    type=click.IntRange(min=1),
    default=20,
    show_default=True,
    help="Сколько строк запросить и показать.",
)
@_config_option
@_out_option
@_columns_option
@_impersonate_option
@_filter_options
def debug(
    config_path: Path,
    out_dir: Path | None,
    columns: str,
    impersonate: str | None,
    limit: int,
    authority: Sequence[str],
    status: Sequence[str],
    section: Sequence[str],
    group: Sequence[str],
    registry_type: Sequence[str],
) -> None:
    """Показать, что именно возвращает API: колонки, строки и сырой JSON."""
    extended = columns == "extended"
    try:
        settings = load_settings(config_path)
        filters = _make_filters(authority, status, section, group, registry_type)
        payload = build_payload(limit=limit, filters=filters, extended=extended)
        target_dir = out_dir or settings.output_dir
        with _make_client(settings, impersonate) as client:
            body = client.query(payload)
        table = parse_table(body)

        target_dir.mkdir(parents=True, exist_ok=True)
        raw_path = target_dir / RAW_RESPONSE_NAME
        raw_path.write_text(json.dumps(body, ensure_ascii=False, indent=2), encoding="utf-8")
    except (GeolfondError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc

    click.echo(f"POST {API_URL}")
    click.echo(f"limit={limit}, фильтров: {len(filters.items())}, колонок: {columns}")
    click.echo(f"recordCount={table.record_count}, получено строк={table.row_count}")
    click.echo("Колонки:")
    for index, title in enumerate(table.cols):
        click.echo(f"  [{index}] {title} -> {TITLE_TO_FIELD.get(title, '?')}")
    if table.row_count:
        click.echo("Строки (значения обрезаны до 120 символов):")
        for row in table.rows():
            click.echo("  " + " | ".join(_preview(value) for value in row))
    click.echo(f"Сырой ответ: {raw_path}")


@cli.command()
@click.option(
    "--dashboard",
    "dashboard_guid",
    default=DASHBOARD_GUID,
    show_default=True,
    help="guid дашборда из ссылки viewer/public?dashboardGuid=...",
)
@click.option(
    "--check",
    "check_only",
    is_flag=True,
    help="Завершиться с кодом 1, если структура разошлась с COLUMNS из query.py.",
)
@click.option("--no-save", is_flag=True, help="Не сохранять JSON структуры дашборда.")
@_config_option
@_out_option
@_impersonate_option
def guids(
    config_path: Path,
    out_dir: Path | None,
    impersonate: str | None,
    dashboard_guid: str,
    check_only: bool,
    no_save: bool,
) -> None:
    """Запросить guid-ы дашборда: лист, виджет и колонки (без DevTools)."""
    try:
        settings = load_settings(config_path)
        with _make_client(settings, impersonate) as client:
            result = client.fetch_dashboard(dashboard_guid)
        dashboard = parse_dashboard(result)
        problems = check_dashboard(dashboard)
        saved = None
        if not no_save:
            target_dir = out_dir or settings.output_dir
            target_dir.mkdir(parents=True, exist_ok=True)
            saved = target_dir / DASHBOARD_RESPONSE_NAME
            saved.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    except (GeolfondError, OSError) as exc:
        raise click.ClickException(str(exc)) from exc

    click.echo(f"Дашборд: {dashboard.name or 'без названия'}")
    click.echo(f"guid: {dashboard.guid or dashboard_guid}")
    if dashboard.last_modified:
        click.echo(f"изменён: {dashboard.last_modified}")
    for sheet in dashboard.sheets:
        click.echo(f"Лист {sheet.guid} — {sheet.name} (виджетов: {len(sheet.widgets)})")

    found = dashboard.find_widget(WIDGET_GUID)
    if found is None:
        click.echo(f"Виджет {WIDGET_GUID} на дашборде не найден.")
    else:
        _, widget = found
        expected = {column.attribute: column.guid for column in COLUMNS}
        click.echo(
            f"Колонки виджета {widget.guid} ({widget.type or '?'}, "
            f"группа мер {widget.measure_group or '?'}):"
        )
        for column in widget.columns:
            if column.attribute not in expected:
                mark = "колонки нет в query.py"
            elif expected[column.attribute] == column.guid:
                mark = "совпадает"
            else:
                mark = f"в query.py {expected[column.attribute]}"
            click.echo(f"  {column.attribute} -> {column.guid} ({mark})")

    if problems:
        click.echo(f"Проверка COLUMNS: расхождений — {len(problems)}")
        for problem in problems:
            click.echo(f"  ! {problem}")
        if check_only:
            raise click.ClickException("структура дашборда разошлась с query.py")
    else:
        click.echo(f"Проверка COLUMNS: все {len(COLUMNS)} колонок совпадают")
    if saved is not None:
        click.echo(f"Структура дашборда: {saved}")


@cli.command()
def info() -> None:
    """Сведения о программе."""
    click.echo(f"geolfond {__version__} — реестр лицензий АСЛН (Роснедра)")
    click.echo(f"API: {API_URL}")
    click.echo(
        f"Колонок в выгрузке: {len(COLUMNS)} базовых + {len(EXTENDED_COLUMNS)} дополнительных"
    )
    click.echo("Команды: init, download, history, update (up), cache, debug, guids, info")
    click.echo("Маскировка под браузер: curl_cffi (настройка impersonate).")


if __name__ == "__main__":
    cli()

