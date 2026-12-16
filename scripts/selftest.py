"""Kiçik özünü-yoxlama (əlavə asılılıq yoxdur — pytest lazım deyil).

    python scripts/selftest.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))

from src.config import Settings  # noqa: E402
from src.http_client import _backoff  # noqa: E402
from src.metrics import RequestStats  # noqa: E402
from src.transform import ValidationError, validate  # noqa: E402


def _settings() -> Settings:
    return Settings.from_env()


def _frame(rows: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"])
    df["temp_c"] = df["temp_c"].astype("float64")
    df["pm25"] = df["pm25"].astype("float64")
    df["day"] = df["ts"].dt.strftime("%Y-%m-%d")
    return df


def _valid_frame(day: str = "2026-11-01") -> pd.DataFrame:
    rows = [
        {"sensor": f"S22-{s}", "city": "Quba", "ts": f"{day}T{h:02d}:00:00",
         "temp_c": 10.0, "pm25": 20.0}
        for s in range(1, 6) for h in range(24)
    ]
    return _frame(rows)


def check_backoff() -> None:
    s = _settings()
    assert _backoff(1, s) == s.backoff_base_s, "1-ci cəhd 1 saniyə olmalıdır"
    assert _backoff(2, s) == 2 * s.backoff_base_s
    assert _backoff(3, s) == 4 * s.backoff_base_s
    assert _backoff(50, s) == s.backoff_cap_s, "tavan işləməlidir"
    print(f"  OK  backoff: 1→{_backoff(1, s)}  2→{_backoff(2, s)}  3→{_backoff(3, s)}  "
          f"50→{_backoff(50, s)} (tavan)")


def check_stats() -> None:
    st = RequestStats()
    st.add_wait(1.23456)
    st.add_wait(3.5)
    assert st.max_wait_s == 3.5
    assert abs(st.total_wait_s - 4.73) < 0.02, st.total_wait_s
    print(f"  OK  sayğac: max={st.max_wait_s} cəmi={st.total_wait_s}")


def check_validation() -> None:
    validate(_valid_frame(), "2026-11-01")
    print("  OK  validasiya: düzgün data keçdi")

    cases = {
        "boş data": _valid_frame().iloc[0:0],
        "başqa gün": _valid_frame("2026-11-02"),
        "mənfi pm25": _valid_frame().assign(pm25=-1.0),
        "natamam saat": _valid_frame().iloc[:-1],
    }
    for name, df in cases.items():
        try:
            validate(df, "2026-11-01")
        except ValidationError:
            print(f"  OK  validasiya: '{name}' rədd edildi")
        else:
            raise AssertionError(f"'{name}' üçün ValidationError gözlənilirdi")


def main() -> int:
    print("Özünü-yoxlama:")
    check_backoff()
    check_stats()
    check_validation()
    print("Hamısı keçdi.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
