"""Konfiqurasiya — bütün parametrlər mühit dəyişənlərindən oxunur.

Kodda heç bir "sehrli rəqəm" və heç bir sirr saxlanmır: eyni kod test və
istehsal mühitində fərqli dəyişənlərlə işləyir (dərslik, bölmə 3.3).

Dəyişənlər:
    W4_API_URL       API ünvanı            (default: http://localhost:8000/v1/readings)
    W4_DB_PATH       DuckDB faylı          (default: data/gold.duckdb)
    W4_DATA_DIR      data qovluğu          (default: data)
    W4_TIMEOUT       sorğu timeout, san    (default: 5)
    W4_MAX_TRIES     cəhd sayı             (default: 6)
    W4_PAGE_SIZE     səhifə ölçüsü         (default: 20)
    W4_BACKOFF_BASE  ilk gecikmə, san      (default: 1.0)
    W4_BACKOFF_CAP   maksimum gecikmə, san (default: 16)
    W4_JITTER        jitter həddi, san     (default: 1.0)
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_DIR = Path(
    os.getenv("W4_PROJECT_DIR", Path(__file__).resolve().parents[1])
).resolve()


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return default if raw in (None, "") else float(raw)


def _int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return default if raw in (None, "") else int(raw)


@dataclass(frozen=True)
class Settings:
    """Bir pipeline işə salınması üçün dondurulmuş konfiqurasiya."""

    api_url: str
    db_path: str
    data_dir: Path
    log_file: Path
    timeout_s: float
    max_tries: int
    page_size: int
    backoff_base_s: float
    backoff_cap_s: float
    jitter_s: float

    @classmethod
    def from_env(cls) -> "Settings":
        data_dir = Path(os.getenv("W4_DATA_DIR", PROJECT_DIR / "data")).resolve()
        return cls(
            api_url=os.getenv("W4_API_URL", "http://localhost:8000/v1/readings"),
            db_path=str(Path(os.getenv("W4_DB_PATH", data_dir / "gold.duckdb")).resolve()),
            data_dir=data_dir,
            log_file=Path(os.getenv("W4_LOG_FILE", PROJECT_DIR / "logs" / "pipeline.log")),
            timeout_s=_float("W4_TIMEOUT", 5.0),
            max_tries=_int("W4_MAX_TRIES", 6),
            page_size=_int("W4_PAGE_SIZE", 20),
            backoff_base_s=_float("W4_BACKOFF_BASE", 1.0),
            backoff_cap_s=_float("W4_BACKOFF_CAP", 16.0),
            jitter_s=_float("W4_JITTER", 1.0),
        )

    # --- yollar ---------------------------------------------------------
    def bronze_dir(self, day: str) -> Path:
        return self.data_dir / "bronze" / day

    def silver_file(self, day: str) -> Path:
        return self.data_dir / "silver" / f"day={day}" / "readings.parquet"
