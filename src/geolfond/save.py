"""Сохранение выгрузки в файлы."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any, Final

import pandas as pd
from openpyxl import Workbook

from .errors import SaveError

log = logging.getLogger(__name__)

SUPPORTED_FORMATS: Final[tuple[str, ...]] = ("xlsx", "csv", "json")
DEFAULT_NAME: Final = "asln_licenses"
DEFAULT_HISTORY_NAME: Final = "asln_history"

#: Книга с постоянным именем: к ней подключаются внешние отчёты (Power Query, BI).
LATEST_WORKBOOK_NAME: Final = "rgrf_asln_latest"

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


def _cell(value: object) -> object:
    """Значение для openpyxl: пустое -> ``None``, длинные строки обрезаются."""
    if value is None:
        return None
    if isinstance(value, str):
        return value[:EXCEL_CELL_LIMIT]
    try:
        if pd.isna(value):
            return None
    except TypeError, ValueError:  # pragma: no cover - защита от экзотических типов
        pass
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item"):  # numpy-скаляры
        return value.item()
    return value


def _append_frame(sheet: Any, df: pd.DataFrame) -> None:
    """Записать DataFrame на лист: заголовок, затем строки потоком."""
    sheet.append([str(name) for name in df.columns])
    for row in df.itertuples(index=False, name=None):
        sheet.append([_cell(value) for value in row])


def save_workbook(
    sheets: Sequence[tuple[str, pd.DataFrame]],
    *,
    out_dir: Path,
    name: str,
    dated: bool = True,
) -> Path:
    """Записать книгу Excel: по листу на каждый DataFrame.

    Используется режим ``write_only``: книга на сотни тысяч строк пишется без
    накопления всех ячеек в памяти (обычный режим openpyxl на таком объёме
    занимает гигабайты и пишет минутами).

    Книга заменяется атомарно: сначала пишется во временный файл рядом, затем
    переименовывается на место прежней. Внешний читатель (Power Query, BI,
    скрипт) видит либо старую книгу целиком, либо новую целиком — но никогда
    недописанную.
    """
    if not sheets:
        raise SaveError("не задан ни один лист")

    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise SaveError(f"не удалось создать каталог {out_dir}: {exc}") from exc

    stem = f"{name}_{date.today():%Y%m%d}" if dated else name
    path = out_dir / f"{stem}.xlsx"
    temp = path.with_name(f"{path.name}.tmp")
    workbook = Workbook(write_only=True)
    for title, frame in sheets:
        sheet = workbook.create_sheet(title)
        sheet.freeze_panes = "A2"
        _append_frame(sheet, frame)
        log.info("Лист «%s»: %d строк", title, len(frame))
    try:
        workbook.save(temp)
        temp.replace(path)
    except OSError as exc:
        temp.unlink(missing_ok=True)
        raise SaveError(
            f"не удалось сохранить {path}: {exc} (возможно, файл открыт в Excel?)"
        ) from exc
    log.info("Сохранено: %s (листов: %d)", path, len(sheets))
    return path
