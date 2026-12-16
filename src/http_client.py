"""Etibarlı HTTP klienti: timeout, status koduna görə qərar, backoff + jitter.

Qaydalar (dərslik, cədvəl 2.2):
    400/401/403/404 → dayan, təkrar etmək kömək etmir
    429             → Retry-After başlığı qədər gözlə, sonra təkrarla
    5xx             → eksponensial gecikmə + jitter ilə təkrarla
    timeout / bağlantı xətası → eyni qayda ilə təkrarla
"""

from __future__ import annotations

import logging
import random
import time
import warnings

import requests

from src.config import Settings
from src.metrics import RequestStats

log = logging.getLogger("w4.http")

RETRYABLE = {429, 500, 502, 503, 504}
FATAL = {400, 401, 403, 404}


class ApiError(RuntimeError):
    """Bərpa olunmayan API xətası — pipeline dayanmalıdır."""


def _backoff(attempt: int, settings: Settings) -> float:
    """1, 2, 4, 8, ... saniyə, tavan ilə məhdudlaşdırılmış."""
    return min(settings.backoff_cap_s, settings.backoff_base_s * 2 ** (attempt - 1))


def make_session() -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = "de-w4-M2026201206/1.0 (+AzTU week4)"
    session.headers["Accept"] = "application/json"
    return session


def get_json(
    session: requests.Session,
    url: str,
    params: dict,
    settings: Settings,
    stats: RequestStats,
    *,
    day: str,
    page: int,
) -> tuple[dict, str]:
    """Bir səhifəni gətirir; uğursuzluqda backoff + jitter ilə təkrarlayır.

    Qaytarır: (JSON obyekti, xam cavab mətni — bronze üçün).
    """
    last_error = ""
    for attempt in range(1, settings.max_tries + 1):
        retry_after = ""
        try:
            resp = session.get(url, params=params, timeout=settings.timeout_s)
        except (requests.Timeout, requests.ConnectionError) as exc:
            stats.requests += 1
            stats.connection_errors += 1
            last_error = type(exc).__name__
            wait_s = _backoff(attempt, settings) + random.uniform(0, settings.jitter_s)
            log.warning(
                "HTTP day=%s page=%d attempt=%d/%d error=%s wait_s=%.2f",
                day, page, attempt, settings.max_tries, last_error, wait_s,
            )
            if attempt == settings.max_tries:
                break
            stats.retries += 1
            stats.add_wait(wait_s)
            time.sleep(wait_s)
            continue

        stats.requests += 1
        status = resp.status_code

        if status == 200:
            stats.ok += 1
            try:
                payload = resp.json()
            except ValueError as exc:  # 200, amma JSON deyil — bu, artıq sxem xətasıdır
                raise ApiError(f"day={day} page={page}: cavab JSON deyil ({exc})") from exc
            return payload, resp.content.decode("utf-8")

        if status in FATAL:
            stats.http_4xx_fatal += 1
            raise ApiError(
                f"day={day} page={page}: HTTP {status} — sorğu səhvdir, təkrar mənasızdır"
            )

        if status == 429:
            stats.http_429 += 1
        elif status == 503:
            stats.http_503 += 1
        elif 500 <= status < 600:
            stats.http_5xx_other += 1
        else:
            # 3xx kimi gözlənilməyən kod: təkrar cəhd etmək təhlükəsizdir
            stats.http_5xx_other += 1

        retry_after = (resp.headers.get("Retry-After") or "").strip()
        if retry_after:
            try:
                base_wait = float(retry_after)          # serverin dediyinə hörmət
            except ValueError:
                base_wait = _backoff(attempt, settings)
            wait_s = base_wait + random.uniform(0, settings.jitter_s)
        else:
            wait_s = _backoff(attempt, settings) + random.uniform(0, settings.jitter_s)

        last_error = f"HTTP {status}"
        log.warning(
            "HTTP day=%s page=%d attempt=%d/%d status=%d retry_after=%s wait_s=%.2f",
            day, page, attempt, settings.max_tries, status, retry_after or "-", wait_s,
        )

        if attempt == settings.max_tries:
            break
        stats.retries += 1
        stats.add_wait(wait_s)
        time.sleep(wait_s)

    raise ApiError(
        f"day={day} page={page}: {settings.max_tries} cəhddən sonra alınmadı ({last_error})"
    )
