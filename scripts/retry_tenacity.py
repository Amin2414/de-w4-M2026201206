"""«Maraqlı məsləhət»: eyni retry məntiqini tenacity ilə yazmaq və müqayisə.

Əvvəlcə:  pip install tenacity
Sonra:    python scripts/retry_tenacity.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import requests
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

API = "http://localhost:8000/v1/readings"
RETRYABLE = {429, 500, 502, 503, 504}


class RetryableError(RuntimeError):
    pass


def _log_attempt(state: RetryCallState) -> None:
    exc = state.outcome.exception() if state.outcome else None
    print(f"    cəhd {state.attempt_number}: {type(exc).__name__ if exc else '-'} — "
          f"növbəti cəhdə {state.next_action.sleep:.2f} san")


@retry(
    retry=retry_if_exception_type(RetryableError),
    stop=stop_after_attempt(6),
    wait=wait_exponential_jitter(initial=1, max=16, jitter=1),
    before_sleep=_log_attempt,
    reraise=True,
)
def get_with_tenacity(day: str, page: int = 1, per_page: int = 20) -> dict:
    resp = requests.get(API, params={"date": day, "page": page, "per_page": per_page}, timeout=5)
    if resp.status_code in RETRYABLE:
        raise RetryableError(f"HTTP {resp.status_code}")
    resp.raise_for_status()
    return resp.json()


def main() -> int:
    print("tenacity ilə 6 səhifə oxunur (uğursuz cəhdlər çap olunur):")
    t0 = time.perf_counter()
    total = 0
    for page in range(1, 7):
        payload = get_with_tenacity("2026-11-01", page=page)
        total += len(payload["items"])
        print(f"  səhifə {page}: {len(payload['items'])} sətir")
    print(f"\nCəmi {total} sətir, {time.perf_counter() - t0:.1f} san")
    print("Qeyd: öz kodumuzda (src/http_client.py) Retry-After başlığı da nəzərə alınır;")
    print("tenacity-nin wait_exponential_jitter-i yalnız eksponensial gecikmə + jitter verir.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
