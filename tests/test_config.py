"""Тесты конфигурации."""

from __future__ import annotations

from pathlib import Path

import pytest

from geolfond.config import (
    DEFAULT_CONFIG_PATH,
    TEMPLATE,
    Settings,
    load_settings,
    write_default_config,
)
from geolfond.errors import ConfigError

REPO_ROOT = Path(__file__).parents[1]


def test_missing_file_gives_defaults(tmp_path: Path) -> None:
    assert load_settings(tmp_path / "absent.toml") == Settings()


def test_example_config_is_valid() -> None:
    """config.example.toml должен читаться и совпадать с умолчаниями."""
    assert load_settings(REPO_ROOT / "config.example.toml") == Settings()


def test_template_is_valid_and_loads(tmp_path: Path) -> None:
    path = write_default_config(tmp_path / "config.toml")

    text = path.read_text(encoding="utf-8")
    assert 'output_dir = "data"' in text
    assert load_settings(path) == Settings()


def test_existing_file_is_kept(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('output_dir = "custom"\n', encoding="utf-8")

    assert write_default_config(path) == path
    assert load_settings(path).output_dir == Path("custom")

    write_default_config(path, force=True)
    assert load_settings(path) == Settings()


def test_full_config(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        'output_dir = "out"\n'
        'formats = ["csv", "json"]\n'
        "timeout = 30\n"
        "retries = 5\n"
        "verify_ssl = false\n"
        'proxy = "socks5h://127.0.0.1:1080"\n'
        'impersonate = "Firefox"\n',
        encoding="utf-8",
    )

    assert load_settings(path) == Settings(
        output_dir=Path("out"),
        formats=("csv", "json"),
        timeout=30.0,
        retries=5,
        verify_ssl=False,
        proxy="socks5h://127.0.0.1:1080",
        impersonate="firefox",
    )


@pytest.mark.parametrize("value", ["", "none", "OFF", "  "])
def test_impersonate_can_be_disabled(tmp_path: Path, value: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(f'impersonate = "{value}"\n', encoding="utf-8")

    assert load_settings(path).impersonate is None


def test_impersonate_defaults_to_chrome() -> None:
    assert Settings().impersonate == "chrome"
    assert 'impersonate = "chrome"' in TEMPLATE


def test_cache_dir_defaults_to_data_cache() -> None:
    assert Settings().cache_dir == Path("data/cache")
    assert 'cache_dir = "data/cache"' in TEMPLATE


def test_cache_dir_from_config(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('cache_dir = "cache"\n', encoding="utf-8")

    assert load_settings(path).cache_dir == Path("cache")


def test_single_format_as_string(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text('formats = "csv"\n', encoding="utf-8")

    assert load_settings(path).formats == ("csv",)


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("unknown = 1\n", "неизвестные параметры"),
        ('formats = []\n', "formats"),
        ('formats = ["parquet"]\n', "неизвестные форматы"),
        ('output_dir = ""\n', "output_dir"),
        ('cache_dir = ""\n', "cache_dir"),
        ('timeout = "быстро"\n', "timeout"),
        ("retries = 0\n", "retries"),
        ('verify_ssl = "да"\n', "verify_ssl"),
        ('proxy = ""\n', "proxy"),
        ("impersonate = 5\n", "impersonate"),
        ("не TOML", "TOML"),
    ],
)
def test_invalid_config(tmp_path: Path, content: str, message: str) -> None:
    path = tmp_path / "config.toml"
    path.write_text(content, encoding="utf-8")

    with pytest.raises(ConfigError, match=message):
        load_settings(path)


def test_default_path_constant() -> None:
    assert DEFAULT_CONFIG_PATH.name == "config.toml"
