"""Extract: bütün səhifələri generatorla oxuyur, xam cavabı bronze-a yazır."""

from __future__ import annotations

import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from src.config import Settings
from src.http_client import get_json, make_session
from src.metrics import RequestStats

log = logging.getLogger("w4.extract")


def iter_pages(
    day: str,
    settings: Settings,
    stats: RequestStats,
    session,
) -> Iterator[tuple[int, dict, str]]:
    """Offset (page) səhifələməsi — generator.

    Səhifə tam dolmayanda (len(items) < per_page) dayanırıq: sonuncu səhifəni
    artıq bir boş sorğu ilə yoxlamağa ehtiyac qalmır.
    """
    page = 1
    while True:
        payload, raw = get_json(
            session,
            settings.api_url,
            {"date": day, "page": page, "per_page": settings.page_size},
            settings,
            stats,
            day=day,
            page=page,
        )
        items = payload.get("items") or []
        stats.pages += 1
        log.info("EXTRACT day=%s page=%d items=%d", day, page, len(items))
        yield page, payload, raw
        if len(items) < settings.page_size:
            return
        page += 1


def extract_day(day: str, settings: Settings, stats: RequestStats) -> dict:
    """Bir günün xam datasını bronze/<tarix>/page_<n>.json kimi yazır.

    Bronze partisiyası hər işə salınmada tamamilə əvəz olunur (idempotent).
    """
    out_dir = settings.bronze_dir(day)
    if out_dir.exists():
        shutil.rmtree(out_dir)          # köhnə partisiya qalmasın
    out_dir.mkdir(parents=True, exist_ok=True)

    session = make_session()
    rows = 0
    pages = 0
    city = None
    for page, payload, raw in iter_pages(day, settings, stats, session):
        (out_dir / f"page_{page}.json").write_text(raw, encoding="utf-8")
        rows += len(payload.get("items") or [])
        pages += 1
        city = payload.get("city", city)

    meta = {
        "day": day,
        "url": settings.api_url,
        "city": city,
        "page_size": settings.page_size,
        "pages": pages,
        "rows": rows,
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "max_tries": settings.max_tries,
        "timeout_s": settings.timeout_s,
    }
    (out_dir / "_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    log.info(
        "EXTRACT day=%s bitdi: pages=%d rows=%d city=%s dir=%s",
        day, pages, rows, city, out_dir,
    )
    return {"day": day, "pages": pages, "rows": rows, "city": city, "bronze_dir": str(out_dir)}
