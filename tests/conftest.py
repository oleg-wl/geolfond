"""Общие фикстуры тестов."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture(scope="session")
def response_body() -> dict[str, Any]:
    """Реальный ответ API (limit=5), сохранённый 2026-11-27."""
    return json.loads((DATA_DIR / "response_page.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def reference_payload() -> dict[str, Any]:
    """Тело исходного запроса дашборда (``Запрос_новый.txt``)."""
    return json.loads((DATA_DIR / "payload_reference.json").read_text(encoding="utf-8"))
