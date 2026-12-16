"""Load: silver → gold (DuckDB), (sensor, day) açarı ilə idempotent upsert."""

from __future__ import annotations

import logging

import duckdb

from src.config import Settings

log = logging.getLogger("w4.load")

DDL = """
CREATE TABLE IF NOT EXISTS gold_sensor_day (
    sensor           VARCHAR   NOT NULL,
    day              DATE      NOT NULL,
    city             VARCHAR   NOT NULL,
    temp_avg_c       DOUBLE    NOT NULL,
    pm25_max         DOUBLE    NOT NULL,
    pm25_hours_gt35  INTEGER   NOT NULL,
    readings         INTEGER   NOT NULL,
    loaded_at        TIMESTAMP NOT NULL,
    PRIMARY KEY (sensor, day)
)
"""

UPSERT = """
INSERT INTO gold_sensor_day
    (sensor, day, city, temp_avg_c, pm25_max, pm25_hours_gt35, readings, loaded_at)
SELECT
    sensor,
    day::DATE,
    any_value(city),
    round(avg(temp_c), 2),
    max(pm25),
    CAST(sum(CASE WHEN pm25 > 35 THEN 1 ELSE 0 END) AS INTEGER),
    CAST(count(*) AS INTEGER),
    now()
FROM read_parquet(?)
GROUP BY sensor, day
ON CONFLICT (sensor, day) DO UPDATE SET
    city             = EXCLUDED.city,
    temp_avg_c       = EXCLUDED.temp_avg_c,
    pm25_max         = EXCLUDED.pm25_max,
    pm25_hours_gt35  = EXCLUDED.pm25_hours_gt35,
    readings         = EXCLUDED.readings,
    loaded_at        = EXCLUDED.loaded_at
"""


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """DuckDB bağlantısı.

    DuckDB faylında eyni anda yalnız bir yazıcı ola bilər; hesabat və export
    skriptləri ``read_only=True`` ilə açır ki, paralel işləyən pipeline-ı
    bloklamasın (bu, real olaraq 11-07 run-ında baş verdi — bax DECISIONS).
    """
    con = duckdb.connect(settings.db_path, read_only=read_only)
    if not read_only:
        con.execute(DDL)
    return con


def connect_readonly(settings: Settings) -> duckdb.DuckDBPyConnection:
    return connect(settings, read_only=True)



def count_day(con: duckdb.DuckDBPyConnection, day: str) -> int:
    return con.execute(
        "SELECT count(*) FROM gold_sensor_day WHERE day = ?::DATE", [day]
    ).fetchone()[0]


def count_total(con: duckdb.DuckDBPyConnection) -> int:
    return con.execute("SELECT count(*) FROM gold_sensor_day").fetchone()[0]


def load_day(day: str, settings: Settings) -> dict:
    """Bir günün silver faylını gold cədvəlinə yazır (upsert).

    Eyni gün iki dəfə yüklənəndə sətir sayı dəyişmir: (sensor, day) açarı
    PRIMARY KEY-dir və INSERT ... ON CONFLICT DO UPDATE istifadə olunur.
    """
    silver = settings.silver_file(day)
    if not silver.exists():
        raise FileNotFoundError(f"day={day}: silver faylı yoxdur ({silver})")

    con = connect(settings)
    try:
        before_day = count_day(con, day)
        before_total = count_total(con)

        con.execute("BEGIN TRANSACTION")
        con.execute(UPSERT, [str(silver)])
        con.execute("COMMIT")

        after_day = count_day(con, day)
        after_total = count_total(con)
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()

    log.info(
        "LOAD day=%s before_day=%d after_day=%d before_total=%d after_total=%d file=%s",
        day, before_day, after_day, before_total, after_total, silver,
    )
    return {
        "day": day,
        "rows_day": after_day,
        "rows_total": after_total,
        "before_day": before_day,
        "changed": after_total - before_total,
    }


def export_csv(settings: Settings, out_path) -> int:
    """Gold cədvəlini CSV kimi çıxarır (repo-da sübut üçün)."""
    con = connect(settings)
    try:
        con.execute(
            f"COPY (SELECT * FROM gold_sensor_day ORDER BY day, sensor) "
            f"TO '{out_path}' (HEADER, DELIMITER ',')"
        )
        return count_total(con)
    finally:
        con.close()
