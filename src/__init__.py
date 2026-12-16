"""Həftə 4 — etibarsız API-dən idempotent ETL pipeline (AzTU, M2026201206)."""

import warnings

# requests 2.32 hələ də köhnə urllib3 sürət versiyasını yoxlayır; bu mühitdə
# urllib3 2.6 işləyir və xəbərdarlıq sadəcə səs-küydür (requests import-undan
# əvvəl söndürmək lazımdır).
warnings.filterwarnings("ignore", message=".*doesn't match a supported version.*")

__all__ = ["config", "extract", "http_client", "load", "metrics", "pipeline", "transform"]
