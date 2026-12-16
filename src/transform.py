"""Transform: bronze JSON → silver Parquet (tiplər, dublikatlar, validasiya)."""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pandas as pd

from src.config import Settings

log = logging.getLogger("w4.transform")

SILVER_COLUMNS = ["sensor", "city", "ts", "temp_c", "pm25", "day"]
TEMP_RANGE = (-60.0, 60.0)
FAKE_ROW = object()


class ValidationError(ValueError):
    """Silver datanı yükləməyə qoymamaq üçün dayandırıcı yoxlama xətası."""


def _read_bronze(day: str, settings: Settings) -> tuple[list[dict], int]:
    bronze_dir = settings.bronze_dir(day)
    files = sorted(bronze_dir.glob("page_*.json"), key=lambda p: int(p.stem.split("_")[1]))
    if not files:
        raise ValidationError(f"day={day}: bronze qovluğunda səhifə yoxdur ({bronze_dir})")

    rows: list[dict] = []
    for path in files:
        doc = json.loads(path.read_text(encoding="utf-8"))
        rows.extend(doc.get("items") or [])
    return rows, len(files)


def validate(df: pd.DataFrame, day: str) -> None:
    """Ucuz, amma real yoxlamalar: boş data, səhv tip, sərhəddən kənar dəyər."""
    if df.empty:
        raise ValidationError(f"day={day}: transformdan boş DataFrame çıxdı")

    missing = [c for c in SILVER_COLUMNS if c not in df.columns]
    if missing:
        raise ValidationError(f"day={day}: sütunlar çatışmır: {missing}")

    if not pd.api.types.is_datetime64_any_dtype(df["ts"]):
        raise ValidationError(f"day={day}: ts sütunu datetime deyil")

    wrong_day = (df["ts"].dt.strftime("%Y-%m-%d") != day).sum()
    if wrong_day:
        raise ValidationError(f"day={day}: {wrong_day} sətir başqa günə aiddir")

    if df[["temp_c", "pm25"]].isna().any().any():
        raise ValidationError(f"day={day}: temp_c / pm25 sütununda NULL var")

    t_min, t_max = TEMP_RANGE
    if not df["temp_c"].between(t_min, t_max).all():
        raise ValidationError(f"day={day}: temp_c {t_min}..{t_max} aralığından kənardır")
    if (df["pm25"] < 0).any():
        raise ValidationError(f"day={day}: mənfi pm25 dəyəri var")

    per_sensor = df.groupby("sensor")["ts"].nunique()
    if (per_sensor != 24).any():
        bad = per_sensor[per_sensor != 24].to_dict()
        raise ValidationError(f"day={day}: natamam sensor saatları: {bad}")


def transform_day(day: str, settings: Settings) -> dict:
    """Bir günün bronze səhifələrini silver Parquet faylına çevirir."""
    rows, pages = _read_bronze(day, settings)
    n_in = len(rows)
    log.info("TRANSFORM day=%s bronze_pages=%d bronze_rows=%d", day, pages, n_in)

    df = pd.DataFrame(rows)
    required = {"sensor", "city", "ts", "temp_c", "pm25"}
    if not required.issubset(df.columns):
        raise ValidationError(f"day={day}: JSON-da gözlənilməyən sxem: {sorted(df.columns)}")

    df["ts"] = pd.to_datetime(df["ts"], format="%Y-%m-%dT%H:%M:%S", errors="raise")
    df["temp_c"] = pd.to_numeric(df["temp_c"], errors="coerce").astype("float64")
    df["pm25"] = pd.to_numeric(df["pm25"], errors="coerce").astype("float64")
    df["sensor"] = df["sensor"].astype("string")
    df["city"] = df["city"].astype("string")
    df["day"] = df["ts"].dt.strftime("%Y-%m-%d")

    before = len(df)
    df = df.drop_duplicates(subset=["sensor", "ts"], keep="first").reset_index(drop=True)
    duplicate_rows = before - len(df)

    df = df[SILVER_COLUMNS].sort_values(["sensor", "ts"]).reset_index(drop=True)
    validate(df, day)

    out = settings.silver_file(day)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out, index=False)

    log.info(
        "TRANSFORM day=%s bitdi: rows=%d duplicates_dropped=%d sensors=%d file=%s",
        day, len(df), duplicate_rows, df["sensor"].nunique(), out,
    )
    return {
        "day": day,
        "rows": len(df),
        "duplicates_dropped": duplicate_rows,
        "sensors": int(df["sensor"].nunique()),
        "silver_file": str(out),
    }
