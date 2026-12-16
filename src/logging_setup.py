"""Logging qurğusu — həm konsol, həm fayl, eyni format (dərslik, bölmə 3.4)."""

from __future__ import annotations

import logging

from src.config import Settings

FORMAT = "%(asctime)s %(levelname)-7s %(name)-12s %(message)s"
_configured_for: str | None = None


def setup_logging(settings: Settings, level: int = logging.INFO) -> logging.Logger:
    """loglar logs/pipeline.log faylına əlavə olunur (append).

    Funksiya təkrar çağırıla bilər (Airflow hər taskda yenidən import edir):
    handler-lər bir dəfə qurulur.
    """
    global _configured_for
    settings.log_file.parent.mkdir(parents=True, exist_ok=True)

    root = logging.getLogger("w4")
    root.setLevel(level)

    target = str(settings.log_file.resolve())
    if _configured_for != target:
        root.handlers.clear()
        fmt = logging.Formatter(FORMAT)

        file_handler = logging.FileHandler(target, encoding="utf-8")
        file_handler.setFormatter(fmt)
        root.addHandler(file_handler)

        console = logging.StreamHandler()
        console.setFormatter(fmt)
        root.addHandler(console)

        root.propagate = False
        _configured_for = target

    return root
