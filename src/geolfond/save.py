"""Сохранение выгрузки в файлы."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Final

import pandas as pd

from .errors import SaveError

log = logging.getLogger(__name__)

SUPPORTED_FORMATS: Final[tuple[str, ...]] = ("xlsx", "csv", "json")
DEFAULT_NAME: Final = "asln_licenses"

#: Лимит длины значения в одной ячейке Excel.
EXCEL_CELL_LIMIT: Final = 32_767


def _fit_for_excel(df: pd.DataFrame) -> pd.DataFrame:
    """Обрезать строки длиннее лимита ячейки Excel.

    openpyxl молча обрезает такие значения до 32 767 символов, поэтому делаем
    это явно и предупреждаем в логе. Длинными бывают координаты участков недр.
    """
    result = df
    for name in df.columns:
        series = df[name]
        if not pd.api.types.is_string_dtype(series):
            continue
        mask = series.str.len().fillna(0) > EXCEL_CELL_LIMIT
        count = int(mask.sum())
        if not count:
            continue
        if result is df:
            result = df.copy()
        result[name] = series.mask(mask, series.str.slice(0, EXCEL_CELL_LIMIT))
        log.warning(
            "%s: %d значений длиннее %d символов обрезаны (лимит ячейки Excel)",
            name,
            count,
            EXCEL_CELL_LIMIT,
        )
    return result


def save(
    df: pd.DataFrame,
    *,
    out_dir: Path,
    formats: Sequence[str] = ("xlsx",),
    name: str = DEFAULT_NAME,
    dated: bool = True,
) -> list[Path]:
    """Сохранить DataFrame в ``out_dir`` во всех запрошенных форматах.

    * ``xlsx`` — книга Excel (лист ``licenses``);
    * ``csv`` — UTF-8 с BOM и разделителем ``;``, чтобы Excel открывал файл корректно;
    * ``json`` — список объектов, даты в ISO 8601.
    """
    unknown = sorted(set(formats) - set(SUPPORTED_FORMATS))
    if unknown:
        raise SaveError(f"неизвестный формат: {', '.join(unknown)}")
    if not formats:
        raise SaveError("не задан ни один формат сохранения")

    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise SaveError(f"не удалось создать каталог {out_dir}: {exc}") from exc

    stem = f"{name}_{date.today():%Y%m%d}" if dated else name
    paths: list[Path] = []
    for fmt in formats:
        path = out_dir / f"{stem}.{fmt}"
        try:
            if fmt == "xlsx":
                _fit_for_excel(df).to_excel(path, index=False, sheet_name="licenses")
            elif fmt == "csv":
                df.to_csv(path, index=False, sep=";", encoding="utf-8-sig")
            else:
                df.to_json(
                    path,
                    orient="records",
                    force_ascii=False,
                    date_format="iso",
                    indent=2,
                )
        except (OSError, ValueError) as exc:
            raise SaveError(f"не удалось сохранить {path}: {exc}") from exc
        log.info("Сохранено: %s (%d строк)", path, len(df))
        paths.append(path)
    return paths
