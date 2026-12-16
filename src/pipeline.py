"""Pipeline: extract → transform → validate → load (bir gün üçün)."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import sys
from time import perf_counter

from src.config import Settings
from src.extract import extract_day
from src.load import load_day
from src.logging_setup import setup_logging
from src.metrics import RequestStats
from src.transform import transform_day

log = logging.getLogger("w4.pipeline")


def _check_day(day: str) -> str:
    try:
        return dt.date.fromisoformat(day).isoformat()
    except ValueError as exc:
        raise SystemExit(f"Tarix YYYY-MM-DD formatında olmalıdır: {day!r}") from exc


def run(day: str, settings: Settings | None = None) -> dict:
    """Bir günü tam emal edir; nəticə XCom üçün kiçik bir lüğətdir."""
    settings = settings or Settings.from_env()
    setup_logging(settings)
    day = _check_day(day)

    t0 = perf_counter()
    stats = RequestStats()
    log.info("RUN başladı day=%s api=%s max_tries=%d timeout=%.1fs page_size=%d",
             day, settings.api_url, settings.max_tries, settings.timeout_s, settings.page_size)

    try:
        extracted = extract_day(day, settings, stats)
        transformed = transform_day(day, settings)
        loaded = load_day(day, settings)
    except Exception:
        log.exception("RUN uğursuz day=%s requests=%d retries=%d",
                      day, stats.requests, stats.retries)
        raise

    duration = perf_counter() - t0
    log.info(stats.log_line(day))
    log.info(
        "RUN bitdi day=%s pages=%d bronze_rows=%d silver_rows=%d gold_rows=%d "
        "gold_total=%d duration_s=%.2f",
        day, extracted["pages"], extracted["rows"], transformed["rows"],
        loaded["rows_day"], loaded["rows_total"], duration,
    )

    return {
        "day": day,
        "pages": extracted["pages"],
        "bronze_rows": extracted["rows"],
        "silver_rows": transformed["rows"],
        "duplicates_dropped": transformed["duplicates_dropped"],
        "gold_rows": loaded["rows_day"],
        "gold_total": loaded["rows_total"],
        "requests": stats.requests,
        "http_429": stats.http_429,
        "http_503": stats.http_503,
        "retries": stats.retries,
        "max_wait_s": stats.max_wait_s,
        "duration_s": round(duration, 2),
    }


def run_days(days: list[str], settings: Settings | None = None) -> list[dict]:
    settings = settings or Settings.from_env()
    return [run(day, settings) for day in days]


def _print_summary(result: dict) -> None:
    print()
    print(f"=== GÜN YEKUNU: {result['day']} ===")
    print(f"  HTTP sorğu      : {result['requests']}")
    print(f"    429           : {result['http_429']}")
    print(f"    503           : {result['http_503']}")
    print(f"  təkrar cəhd     : {result['retries']}")
    print(f"  ən uzun gözləmə : {result['max_wait_s']:.2f} san")
    print(f"  bronze səhifə   : {result['pages']}")
    print(f"  silver sətir    : {result['silver_rows']} (dublikat atıldı: {result['duplicates_dropped']})")
    print(f"  gold (bu gün)   : {result['gold_rows']} sətir")
    print(f"  gold (cəmi)     : {result['gold_total']} sətir")
    print(f"  müddət          : {result['duration_s']} san")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Həftə 4 pipeline: API → bronze → silver → gold")
    parser.add_argument("day", help="tarix YYYY-MM-DD (backfill üçün istənilən keçmiş gün)")
    parser.add_argument("--days", type=int, default=1,
                        help="birinci tarixdən başlayaraq neçə gün emal olunsun")
    parser.add_argument("--repeat", type=int, default=1,
                        help="eyni günü neçə dəfə işə salmaq (idempotentlik sübutu)")
    args = parser.parse_args(argv)

    start = dt.date.fromisoformat(args.day)
    settings = Settings.from_env()
    setup_logging(settings)

    days = [(start + dt.timedelta(days=i)).isoformat() for i in range(args.days)]
    last = None
    for rep in range(1, args.repeat + 1):
        if args.repeat > 1:
            print(f"\n--- təkrar {rep}/{args.repeat} ---")
        for day in days:
            last = run(day, settings)

    if last is not None:
        _print_summary(last)
        print(f"\nGold cədvəli: {settings.db_path}")
        print(f"Log faylı   : {settings.log_file}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
