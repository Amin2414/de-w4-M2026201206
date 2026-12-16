"""HTTP sorğularının sayğacları — hesabatdakı rəqəmlərin mənbəyi."""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass
class RequestStats:
    """Bir günün extract mərhələsində baş verənlərin sayğacı."""

    requests: int = 0          # atılan bütün HTTP sorğuları (təkrar cəhdlər daxil)
    ok: int = 0                # 200 cavabı
    http_429: int = 0          # rate limit
    http_503: int = 0          # server xətası
    http_5xx_other: int = 0    # 500/502/504
    http_4xx_fatal: int = 0    # 400/401/403/404 — təkrar etmək mənasız
    connection_errors: int = 0 # timeout / bağlantı xətası
    retries: int = 0           # edilən təkrar cəhdlər
    total_wait_s: float = 0.0  # təkrar cəhdlərdə keçən ümumi gözləmə
    max_wait_s: float = 0.0    # ən uzun tək gözləmə
    pages: int = 0             # uğurla oxunmuş səhifələr

    def add_wait(self, wait_s: float) -> None:
        self.total_wait_s = round(self.total_wait_s + wait_s, 3)
        self.max_wait_s = max(self.max_wait_s, round(wait_s, 3))

    def as_dict(self) -> dict:
        d = asdict(self)
        d["total_wait_s"] = round(self.total_wait_s, 2)
        d["max_wait_s"] = round(self.max_wait_s, 2)
        return d

    def log_line(self, day: str) -> str:
        """Log faylındakı yekun sətir — REPORT.md rəqəmləri buradan götürülür."""
        return (
            f"METRIKA day={day} requests={self.requests} http200={self.ok} "
            f"http429={self.http_429} http503={self.http_503} "
            f"http5xx_other={self.http_5xx_other} conn_errors={self.connection_errors} "
            f"retries={self.retries} pages={self.pages} "
            f"total_wait_s={self.total_wait_s:.2f} max_wait_s={self.max_wait_s:.2f}"
        )
