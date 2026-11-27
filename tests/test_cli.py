"""Тесты командной строки с подменённым клиентом API."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, ClassVar

import pytest
from click.testing import CliRunner

import geolfond.cli as cli_module
from geolfond import __version__
from geolfond.api import parse_table
from geolfond.errors import ApiError
from geolfond.query import COLUMNS, DASHBOARD_GUID, Filters
from helpers import DEFAULT_ROW, make_body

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

    def fetch_all(self, filters: Filters | None = None, *, extended: bool = False):
        StubClient.calls.append("fetch_all")
        StubClient.filters = filters
        StubClient.extended = extended
        self._check_error()
        return parse_table(StubClient.body)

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

