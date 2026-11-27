"""Тесты командной строки с подменённым клиентом API."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, ClassVar

import pandas as pd
import pytest
from click.testing import CliRunner

import geolfond.cli as cli_module
from geolfond import __version__
from geolfond.api import parse_table
from geolfond.cache import RawCache
from geolfond.errors import ApiError
from geolfond.query import COLUMNS, DASHBOARD_GUID, LICENSE_SORT_COLUMN, Filters
from helpers import DEFAULT_ROW, make_body, make_extended_body

DATA_DIR = Path(__file__).parent / "data"


def dashboard_result() -> dict[str, Any]:
    """Структура дашборда из сохранённого ответа ``GetDashboardAggregateRoot+Query``."""
    body = json.loads((DATA_DIR / "dashboard.json").read_text(encoding="utf-8"))
    return body["result"]


class StubClient:
    """Заглушка AslnClient: считает вызовы и отдаёт заранее заданный ответ."""

    body: ClassVar[dict[str, Any]] = make_body([DEFAULT_ROW])
    error: ClassVar[Exception | None] = None
    calls: ClassVar[list[str]] = []
    filters: ClassVar[Filters | None] = None
    payload: ClassVar[dict[str, Any] | None] = None
    extended: ClassVar[bool | None] = None
    dashboard: ClassVar[dict[str, Any] | None] = None
    dashboard_guid: ClassVar[str | None] = None
    kwargs: ClassVar[dict[str, Any]] = {}
    page_size: ClassVar[int | None] = None
    cache: ClassVar[Any] = None
    refresh: ClassVar[bool | None] = None
    offline: ClassVar[bool | None] = None

    def __init__(self, **kwargs: Any) -> None:
        StubClient.kwargs = kwargs

    def __enter__(self) -> StubClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        return None

    def close(self) -> None:
        return None

    def query(self, payload: dict[str, Any]) -> dict[str, Any]:
        StubClient.calls.append("query")
        StubClient.payload = payload
        self._check_error()
        return StubClient.body

    def fetch(
        self,
        *,
        limit: int,
        offset: int = 0,
        filters: Filters | None = None,
        extended: bool = False,
    ):
        StubClient.calls.append("fetch")
        StubClient.filters = filters
        StubClient.extended = extended
        self._check_error()
        return parse_table(StubClient.body)

    def fetch_all(
        self,
        filters: Filters | None = None,
        *,
        extended: bool = False,
        cache: Any = None,
        refresh: bool = False,
        offline: bool = False,
    ):
        StubClient.calls.append("fetch_all")
        StubClient.filters = filters
        StubClient.extended = extended
        StubClient.cache = cache
        StubClient.refresh = refresh
        StubClient.offline = offline
        self._check_error()
        return parse_table(StubClient.body)

    def iter_pages(
        self,
        filters: Filters | None = None,
        *,
        extended: bool = False,
        page_size: int = 25_000,
        cache: Any = None,
        refresh: bool = False,
        offline: bool = False,
    ):
        StubClient.calls.append("iter_pages")
        StubClient.filters = filters
        StubClient.extended = extended
        StubClient.page_size = page_size
        StubClient.cache = cache
        StubClient.refresh = refresh
        StubClient.offline = offline
        self._check_error()
        yield parse_table(StubClient.body)

    def fetch_dashboard(self, dashboard_guid: str = "") -> dict[str, Any]:
        StubClient.calls.append("fetch_dashboard")
        StubClient.dashboard_guid = dashboard_guid
        self._check_error()
        assert StubClient.dashboard is not None
        return StubClient.dashboard

    @staticmethod
    def _check_error() -> None:
        if StubClient.error is not None:
            raise StubClient.error


@pytest.fixture
def stub(monkeypatch: pytest.MonkeyPatch) -> type[StubClient]:
    StubClient.calls = []
    StubClient.filters = None
    StubClient.payload = None
    StubClient.error = None
    StubClient.extended = None
    StubClient.dashboard_guid = None
    StubClient.kwargs = {}
    StubClient.page_size = None
    StubClient.cache = None
    StubClient.refresh = None
    StubClient.offline = None
    StubClient.body = make_body([DEFAULT_ROW])
    StubClient.dashboard = dashboard_result()
    monkeypatch.setattr(cli_module, "AslnClient", StubClient)
    return StubClient


def test_info() -> None:
    result = CliRunner().invoke(cli_module.cli, ["info"])

    assert result.exit_code == 0, result.output
    assert __version__ in result.output
    assert "bi.rfgf.ru" in result.output


def test_init_creates_config_and_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)

    result = CliRunner().invoke(cli_module.cli, ["init"])

    assert result.exit_code == 0, result.output
    assert (tmp_path / "config.toml").is_file()
    assert (tmp_path / "data").is_dir()
    assert "config.toml" in result.output


def _invoke(*args: str):
    return CliRunner().invoke(cli_module.cli, list(args))


def test_download_saves_file(tmp_path: Path, stub: type[StubClient]) -> None:
    out = tmp_path / "out"

    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(out),
        "--format",
        "csv",
        "--section",
        "УВС",
    )

    assert result.exit_code == 0, result.output
    assert "Готово: 1 строк" in result.output
    assert len(list(out.glob("*.csv"))) == 1
    assert stub.calls == ["fetch_all"]
    assert stub.filters is not None
    assert stub.filters.registry_section == ("УВС",)
    assert stub.filters.status == ("Действует", "Просрочена")


def test_download_limit_uses_single_page(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "json",
        "--limit",
        "5",
    )

    assert result.exit_code == 0, result.output
    assert stub.calls == ["fetch"]
    assert len(list((tmp_path / "out").glob("*.json"))) == 1


def test_download_extended_columns_by_default(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
    )

    assert result.exit_code == 0, result.output
    assert stub.extended is True


def test_download_basic_columns(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
        "--columns",
        "basic",
    )

    assert result.exit_code == 0, result.output
    assert stub.extended is False


def test_download_reports_api_error(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.error = ApiError("API недоступен")

    result = _invoke(
        "download", "--config", str(tmp_path / "absent.toml"), "--out", str(tmp_path / "out")
    )

    assert result.exit_code == 1
    assert "API недоступен" in result.output


def test_download_rejects_unknown_filter(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download", "--config", str(tmp_path / "absent.toml"), "--section", "Нет такого"
    )

    assert result.exit_code == 2
    assert "Нет такого" in result.output


def test_history_writes_workbook(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()
    out = tmp_path / "out"

    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(out),
        "--page-size",
        "100",
    )

    assert result.exit_code == 0, result.output
    assert "Готово: 1 лицензий, 1 цепочек" in result.output
    assert stub.calls == ["iter_pages"]
    assert stub.filters is not None
    assert stub.filters.authority_level == ()
    assert stub.filters.status == ()
    assert stub.extended is True
    assert stub.page_size == 100

    files = list(out.glob("asln_history_*.xlsx"))
    assert len(files) == 1
    book = pd.read_excel(files[0], sheet_name=None)
    assert list(book) == ["Лицензии", "Цепочки", "Сводка"]
    assert len(book["Лицензии"]) == 1


def test_history_limit_uses_single_page(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()

    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--limit",
        "1",
    )

    assert result.exit_code == 0, result.output
    assert stub.calls == ["fetch"]
    assert stub.filters is not None
    assert stub.filters.status == ()


def test_history_requires_extended_columns(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--limit",
        "1",
    )

    assert result.exit_code == 1
    assert "дополнительные колонки" in result.output


def test_history_builds_cache_for_full_selection(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()
    cache_dir = tmp_path / "cache"

    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--cache-dir",
        str(cache_dir),
        "--page-size",
        "100",
    )

    assert result.exit_code == 0, result.output
    assert stub.cache is not None
    assert stub.cache.path == cache_dir / stub.cache.key
    assert stub.cache.key.startswith("asln-all-extended-")
    assert stub.cache.request == {
        "filters": {},
        "extended": True,
        "sort_column": LICENSE_SORT_COLUMN,
        "page_size": 100,
    }
    assert stub.refresh is False
    assert stub.offline is False


def test_history_offline_and_refresh_flags(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()

    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--cache-dir",
        str(tmp_path / "cache"),
        "--offline",
        "--refresh",
    )

    assert result.exit_code == 0, result.output
    assert stub.offline is True
    assert stub.refresh is True


def test_history_no_cache_flag(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()

    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--no-cache",
    )

    assert result.exit_code == 0, result.output
    assert stub.cache is None


def test_history_offline_rejects_limit(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "history",
        "--config",
        str(tmp_path / "absent.toml"),
        "--offline",
        "--limit",
        "5",
    )

    assert result.exit_code == 2
    assert "--offline" in result.output
    assert stub.calls == []


def test_update_writes_latest_workbook(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()
    out = tmp_path / "out"

    result = _invoke(
        "update",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(out),
        "--page-size",
        "100",
    )

    assert result.exit_code == 0, result.output
    assert "Готово: 1 лицензий, 1 цепочек" in result.output
    assert stub.calls == ["iter_pages"]
    assert stub.extended is True
    assert stub.page_size == 100
    # update — это обновление: страницы кеша перечитываются с сервера.
    assert stub.refresh is True
    assert stub.offline is False

    files = list(out.glob("*.xlsx"))
    assert [path.name for path in files] == ["rgrf_asln_latest.xlsx"]
    book = pd.read_excel(files[0], sheet_name=None)
    assert list(book) == ["Лицензии", "Цепочки", "Сводка"]
    assert len(book["Лицензии"]) == 1


def test_update_replaces_previous_workbook(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()
    out = tmp_path / "out"
    out.mkdir()
    target = out / "rgrf_asln_latest.xlsx"
    target.write_text("прошлая версия", encoding="utf-8")

    result = _invoke("update", "--config", str(tmp_path / "absent.toml"), "--out", str(out))

    assert result.exit_code == 0, result.output
    assert pd.read_excel(target, sheet_name="Лицензии").shape[0] == 1
    # Книга подменяется атомарно: временный файл не остаётся на диске.
    assert list(out.glob("*.tmp")) == []
    assert [path.name for path in out.iterdir()] == ["rgrf_asln_latest.xlsx"]


def test_update_offline_builds_from_cache(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()

    result = _invoke(
        "update",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--cache-dir",
        str(tmp_path / "cache"),
        "--offline",
    )

    assert result.exit_code == 0, result.output
    assert stub.offline is True
    assert stub.refresh is False


def test_update_offline_rejects_limit(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "update",
        "--config",
        str(tmp_path / "absent.toml"),
        "--offline",
        "--limit",
        "5",
    )

    assert result.exit_code == 2
    assert "--offline" in result.output
    assert stub.calls == []


def test_update_has_short_alias(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.body = make_extended_body()
    out = tmp_path / "out"

    result = _invoke("up", "--config", str(tmp_path / "absent.toml"), "--out", str(out))

    assert result.exit_code == 0, result.output
    assert (out / "rgrf_asln_latest.xlsx").is_file()


def test_update_reports_api_error(tmp_path: Path, stub: type[StubClient]) -> None:
    stub.error = ApiError("API недоступен")

    result = _invoke("update", "--config", str(tmp_path / "absent.toml"), "--out", str(tmp_path))

    assert result.exit_code == 1
    assert "API недоступен" in result.output


def test_download_builds_cache_for_full_selection(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--cache-dir",
        str(tmp_path / "cache"),
    )

    assert result.exit_code == 0, result.output
    assert stub.cache is not None
    assert stub.cache.path.parent == tmp_path / "cache"
    assert stub.cache.key.startswith("asln-filtered-extended-")


def test_download_limit_skips_cache(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
        "--cache-dir",
        str(tmp_path / "cache"),
    )

    assert result.exit_code == 0, result.output
    assert stub.cache is None


def _make_cache(root: Path) -> RawCache:
    """Набор кеша так, как его оставила бы выгрузка истории."""
    cache = RawCache.for_request(
        root,
        filters=Filters(authority_level=(), status=()),
        extended=True,
        sort_column=LICENSE_SORT_COLUMN,
        page_size=100,
    )
    cache.set_total(2)
    cache.put(0, parse_table(make_body([DEFAULT_ROW])))
    return cache


def test_cache_command_lists_sets(tmp_path: Path) -> None:
    root = tmp_path / "cache"
    cache = _make_cache(root)

    result = _invoke("cache", "--config", str(tmp_path / "absent.toml"), "--dir", str(root))

    assert result.exit_code == 0, result.output
    assert cache.key in result.output
    assert "без фильтров (extended)" in result.output
    assert "строк: 1 из 2" in result.output


def test_cache_command_clears_one_set(tmp_path: Path) -> None:
    root = tmp_path / "cache"
    cache = _make_cache(root)

    result = _invoke(
        "cache",
        "--config",
        str(tmp_path / "absent.toml"),
        "--dir",
        str(root),
        "--clear",
        "--name",
        cache.key,
    )

    assert result.exit_code == 0, result.output
    assert "Удалено наборов: 1" in result.output
    assert not cache.path.exists()
    assert "Кеш пуст" in result.output


def test_cache_command_reports_unknown_set(tmp_path: Path) -> None:
    root = tmp_path / "cache"
    _make_cache(root)

    result = _invoke(
        "cache",
        "--config",
        str(tmp_path / "absent.toml"),
        "--dir",
        str(root),
        "--clear",
        "--name",
        "нет-такого",
    )

    assert result.exit_code == 1
    assert "нет набора" in result.output


def test_cache_command_name_requires_clear(tmp_path: Path) -> None:
    result = _invoke("cache", "--config", str(tmp_path / "absent.toml"), "--name", "что-то")

    assert result.exit_code == 2
    assert "--clear" in result.output


@pytest.mark.parametrize(
    ("size", "expected"),
    [(0, "0 Б"), (512, "512 Б"), (1024, "1,0 КБ"), (86_679, "84,6 КБ"), (5 * 1024**3, "5,0 ГБ")],
)
def test_human_size(size: int, expected: str) -> None:
    assert cli_module._human_size(size) == expected


def test_debug_prints_rows_and_saves_raw(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "debug",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path),
        "--limit",
        "2",
    )

    assert result.exit_code == 0, result.output
    assert "recordCount=1" in result.output
    assert "Лицензия -> license_number" in result.output
    assert DEFAULT_ROW["Лицензия"] in result.output

    raw = tmp_path / cli_module.RAW_RESPONSE_NAME
    assert raw.is_file()
    assert "result" in raw.read_text(encoding="utf-8")
    assert stub.payload is not None
    assert stub.payload["RawOlapSettings"]["lazyLoadOptions"]["limit"] == 2


def test_debug_basic_columns_payload(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "debug",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path),
        "--limit",
        "1",
        "--columns",
        "basic",
    )

    assert result.exit_code == 0, result.output
    assert stub.payload is not None
    columns = stub.payload["RawOlapSettings"]["measureGroup"]["columns"]
    assert [column["attributeId"] for column in columns] == [
        column.attribute for column in COLUMNS
    ]


def test_global_debug_flag_enables_logging() -> None:
    result = CliRunner().invoke(cli_module.cli, ["--debug", "info"])

    assert result.exit_code == 0, result.output


def test_download_passes_impersonate_profile(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
        "--impersonate",
        "firefox",
    )

    assert result.exit_code == 0, result.output
    assert stub.kwargs["impersonate"] == "firefox"


def test_download_takes_impersonate_from_config(tmp_path: Path, stub: type[StubClient]) -> None:
    config = tmp_path / "config.toml"
    config.write_text('impersonate = "safari"\n', encoding="utf-8")

    result = _invoke(
        "download",
        "--config",
        str(config),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
    )

    assert result.exit_code == 0, result.output
    assert stub.kwargs["impersonate"] == "safari"


def test_download_can_disable_impersonate(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "download",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path / "out"),
        "--format",
        "csv",
        "--limit",
        "1",
        "--impersonate",
        "",
    )

    assert result.exit_code == 0, result.output
    assert stub.kwargs["impersonate"] is None


def test_guids_prints_dashboard_structure(tmp_path: Path, stub: type[StubClient]) -> None:
    out = tmp_path / "out"

    result = _invoke("guids", "--config", str(tmp_path / "absent.toml"), "--out", str(out))

    assert result.exit_code == 0, result.output
    assert "АСЛН_Действующие лицензии" in result.output
    assert f"date_reg_start -> {COLUMNS[0].guid}" in result.output
    assert f"все {len(COLUMNS)} колонок совпадают" in result.output
    assert stub.calls == ["fetch_dashboard"]
    assert stub.dashboard_guid == DASHBOARD_GUID

    saved = out / cli_module.DASHBOARD_RESPONSE_NAME
    assert saved.is_file()
    assert "АСЛН" in saved.read_text(encoding="utf-8")


def test_guids_uses_custom_dashboard_guid(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "guids",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path),
        "--no-save",
        "--dashboard",
        "0123456789abcdef",
    )

    assert result.exit_code == 0, result.output
    assert stub.dashboard_guid == "0123456789abcdef"


def test_guids_no_save_leaves_no_file(tmp_path: Path, stub: type[StubClient]) -> None:
    result = _invoke(
        "guids",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path),
        "--no-save",
    )

    assert result.exit_code == 0, result.output
    assert not (tmp_path / cli_module.DASHBOARD_RESPONSE_NAME).exists()


def test_guids_check_detects_mismatch(tmp_path: Path, stub: type[StubClient]) -> None:
    dashboard = dashboard_result()
    widget = next(item for item in dashboard["sheets"][0]["widgets"] if "dataSettings" in item)
    widget["dataSettings"]["rawOlapSettings"]["measureGroup"]["columns"][0]["guid"] = "0" * 32
    stub.dashboard = dashboard

    result = _invoke(
        "guids",
        "--config",
        str(tmp_path / "absent.toml"),
        "--out",
        str(tmp_path),
        "--check",
    )

    assert result.exit_code == 1
    assert "расхождений — 1" in result.output
    assert "разошлась с query.py" in result.output

