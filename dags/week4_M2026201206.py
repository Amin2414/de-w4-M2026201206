"""week4_M2026201206 — etibarsız API-dən idempotent ETL pipeline.

Bir DAG run-ı bir günü (logical date = ``ds``) emal edir:

    extract(API → data/bronze/<ds>/page_<n>.json)
        → transform(bronze → data/silver/day=<ds>/readings.parquet)
            → load(silver → DuckDB gold_sensor_day, upsert)

Bütün addımlar idempotentdir; ``ds`` istifadə olunur, ``datetime.now()`` yox —
buna görə eyni DAG həm bugün, həm də bir ay əvvəl üçün düzgün işləyir.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

try:  # Airflow 3.x
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

PROJECT_DIR = Path(
    os.getenv("W4_PROJECT_DIR", Path(__file__).resolve().parents[1])
).resolve()
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

DAG_ID = "week4_M2026201206"
STUDENT_ID = "M2026201206"


@dag(
    dag_id=DAG_ID,
    description="Həftə 4 — etibarsız API → bronze → silver → gold (idempotent upsert)",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    # Tapşırığın pəncərəsi 2026-11-01 … 2026-11-07-dir. `end_date` olmasa,
    # catchup=True DAG açılan kimi bu günə qədər bütün günləri (40+ run)
    # avtomatik yaradır — backfill isə yalnız 7 günü əhatə etməlidir.
    # 23:59:59 yazılır ki, 2026-11-08 üçün run yaranmasın (run_after <= end_date).
    end_date=datetime(2026, 11, 7, 23, 59, 59),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "Amin İsmayılov",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["week4", "etl", "api", STUDENT_ID],
    doc_md=__doc__,
    is_paused_upon_creation=True,
)
def week4_m2026201206():
    """Extract → Transform → Load (XCom ilə yalnız kiçik lüğətlər ötürülür)."""

    @task
    def extract(ds=None) -> dict:
        """API-dən günün bütün səhifələrini çəkir, xam cavabı bronze-a yazır."""
        import logging

        from src.config import Settings
        from src.extract import extract_day
        from src.logging_setup import setup_logging
        from src.metrics import RequestStats

        settings = Settings.from_env()
        setup_logging(settings)
        log = logging.getLogger("w4.pipeline")
        stats = RequestStats()
        log.info("RUN başladı day=%s mənbə=airflow api=%s max_tries=%d",
                 ds, settings.api_url, settings.max_tries)
        info = extract_day(ds, settings, stats)
        info["stats"] = stats.as_dict()
        # Hesabatdakı rəqəmlər bu sətirdən oxunur (CLI ilə eyni format).
        log.info(stats.log_line(ds))
        return info

    @task
    def transform(extract_info: dict) -> dict:
        """Bronze JSON → silver Parquet (tiplər, dublikatlar, validasiya)."""
        from src.config import Settings
        from src.logging_setup import setup_logging
        from src.transform import transform_day

        settings = Settings.from_env()
        setup_logging(settings)  # hər task ayrı prosesdir — log faylı hər birində açılır
        return transform_day(extract_info["day"], settings)

    @task
    def load(transform_info: dict) -> dict:
        """Silver → gold cədvəli, (sensor, day) açarı ilə upsert."""
        from src.config import Settings
        from src.load import load_day
        from src.logging_setup import setup_logging

        settings = Settings.from_env()
        setup_logging(settings)
        return load_day(transform_info["day"], settings)

    load(transform(extract()))


week4_m2026201206()
