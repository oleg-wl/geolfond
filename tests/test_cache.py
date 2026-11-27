"""Тесты кеша сырых ответов API (диск, без сети)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from geolfond.api import RawTable, parse_table
from geolfond.cache import (
    MANIFEST_NAME,
    RawCache,
    clear_datasets,
    describe_request,
    list_datasets,
    request_for,
)
from geolfond.errors import CacheError
from geolfond.query import Filters
from helpers import DEFAULT_ROW, make_body

NO_FILTERS = Filters(authority_level=(), status=())


def table(*rows: dict[str, str]) -> RawTable:
    return parse_table(make_body(list(rows) or [DEFAULT_ROW]))


def test_request_for_normalizes_filters() -> None:
    request = request_for(NO_FILTERS, extended=True, sort_column=2, page_size=100)

    assert request == {
        "filters": {},
        "extended": True,
        "sort_column": 2,
        "page_size": 100,
    }


def test_request_for_uses_dashboard_filters_by_default() -> None:
    request = request_for(extended=False)

    assert request["filters"] == {
        "authority_level": list(Filters().authority_level),
        "status": list(Filters().status),
    }


def test_describe_request() -> None:
    assert describe_request(request_for(NO_FILTERS, extended=True)) == "без фильтров (extended)"
    assert describe_request(request_for(Filters(), extended=False)) == (
        "authority_level: Территориальный, Федеральный, Роснедра, Территориальный орган Роснедр; "
        "status: Действует, Просрочена (basic)"
    )


def test_cache_dir_depends_on_request(tmp_path: Path) -> None:
    one = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=True, page_size=100)
    same = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=True, page_size=100)
    other_page = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=True, page_size=50)
    other_columns = RawCache.for_request(
        tmp_path, filters=NO_FILTERS, extended=False, page_size=100
    )

    assert one.path == same.path
    assert one.key.startswith("asln-all-extended-")
    assert len({one.key, other_page.key, other_columns.key}) == 3


def test_put_and_get_roundtrip(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=False, page_size=100)
    source = table(DEFAULT_ROW)

    path = cache.put(0, source)

    assert path is not None
    assert path.is_file()
    restored = RawCache(cache.path.parent, cache.request).get(0)
    assert restored is not None
    assert restored.cols == source.cols
    assert restored.values == source.values
    assert restored.record_count == source.record_count


def test_manifest_stores_pages_and_total(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS, page_size=100)
    cache.set_total(2)
    cache.put(0, table(DEFAULT_ROW))
    cache.put(100, table(DEFAULT_ROW, {**DEFAULT_ROW, "Лицензия": "КРР022423НП"}))

    manifest = json.loads((cache.path / MANIFEST_NAME).read_text(encoding="utf-8"))

    assert manifest["total"] == 2
    assert manifest["version"] == 1
    assert set(manifest["pages"]) == {"0", "100"}
    assert manifest["pages"]["100"]["rows"] == 2
    assert manifest["pages"]["100"]["file"] == "page_000000100.json.gz"


def test_missing_page_returns_none(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)

    assert cache.get(0) is None
    assert cache.pages == []
    assert cache.rows == 0
    assert cache.total is None


def test_total_survives_reload(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)
    cache.set_total(288_151)

    reloaded = RawCache(cache.path.parent, cache.request)
    assert reloaded.total == 288_151


def test_corrupt_page_is_ignored(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)
    assert cache.put(0, table(DEFAULT_ROW)) is not None
    (cache.path / "page_000000000.json.gz").write_bytes(b"not gzip at all")

    assert cache.get(0) is None


def test_corrupt_manifest_starts_over(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)
    cache.path.mkdir(parents=True)
    (cache.path / MANIFEST_NAME).write_text("не JSON", encoding="utf-8")

    assert cache.total is None
    assert cache.pages == []


def test_manifest_of_other_request_is_ignored(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS, page_size=100)
    cache.set_total(5)
    cache.put(0, table(DEFAULT_ROW))
    manifest_path = cache.path / MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["request"] = {**manifest["request"], "page_size": 999}
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    reloaded = RawCache(cache.path.parent, cache.request)

    assert reloaded.total is None
    assert reloaded.get(0) is None


def test_put_reports_write_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)

    def fail(*args: object, **kwargs: object) -> None:
        raise OSError("нет места на диске")

    monkeypatch.setattr("geolfond.cache._write_page", fail)

    with caplog.at_level("WARNING"):
        assert cache.put(0, table(DEFAULT_ROW)) is None
    assert "нет места на диске" in caplog.text


def test_list_datasets(tmp_path: Path) -> None:
    first = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=False, page_size=100)
    second = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=True, page_size=100)
    first.set_total(1)
    first.put(0, table(DEFAULT_ROW))
    second.set_total(2)
    second.put(0, table(DEFAULT_ROW, DEFAULT_ROW))
    manifest_path = first.path / MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["updated_at"] = "2020-01-01T00:00:00+00:00"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    infos = list_datasets(tmp_path)

    assert [info.path.name for info in infos] == [second.key, first.key]
    assert infos[0].rows == 2
    assert infos[0].total == 2
    assert infos[0].pages == 1
    assert infos[0].request["extended"] is True
    assert infos[0].bytes > 0
    assert infos[0].updated_at is not None


def test_list_datasets_without_directory(tmp_path: Path) -> None:
    assert list_datasets(tmp_path / "absent") == []


def test_clear_datasets_one_name(tmp_path: Path) -> None:
    keep = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=False)
    drop = RawCache.for_request(tmp_path, filters=NO_FILTERS, extended=True)
    keep.put(0, table(DEFAULT_ROW))
    drop.put(0, table(DEFAULT_ROW))

    removed = clear_datasets(tmp_path, name=drop.key)

    assert removed == [drop.path]
    assert not drop.path.exists()
    assert keep.path.is_dir()


def test_clear_datasets_all_and_missing(tmp_path: Path) -> None:
    cache = RawCache.for_request(tmp_path, filters=NO_FILTERS)
    cache.put(0, table(DEFAULT_ROW))

    assert clear_datasets(tmp_path) == [cache.path]
    assert list_datasets(tmp_path) == []
    assert clear_datasets(tmp_path) == []


def test_clear_datasets_unknown_name(tmp_path: Path) -> None:
    with pytest.raises(CacheError, match="нет набора"):
        clear_datasets(tmp_path, name="нет-такого")
