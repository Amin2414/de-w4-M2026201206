"""Gold cədvəlini CSV kimi çıxarır və ən çox PM2.5 aşan sensorları göstərir."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))

from src.config import Settings  # noqa: E402
from src.load import connect_readonly, export_csv  # noqa: E402


def main() -> int:
    settings = Settings.from_env()
    out = settings.data_dir / "gold_sensor_day.csv"
    total = export_csv(settings, str(out).replace("\\", "/"))

    con = connect_readonly(settings)
    try:
        rows = con.execute(
            """
            SELECT sensor, day, temp_avg_c, pm25_max, pm25_hours_gt35, readings
            FROM gold_sensor_day
            ORDER BY pm25_hours_gt35 DESC, pm25_max DESC
            LIMIT 8
            """
        ).fetchall()
        days = con.execute(
            "SELECT day, count(*), round(avg(temp_avg_c), 2) FROM gold_sensor_day "
            "GROUP BY day ORDER BY day"
        ).fetchall()
    finally:
        con.close()

    print(f"gold_sensor_day: {total} sətir -> {out}")
    print()
    print("Günlər üzrə:")
    for day, n, tavg in days:
        print(f"  {day}  sensor={n}  orta_temp={tavg}")
    print()
    print("PM2.5 həddini (>35) ən çox aşan sensorlar:")
    print("  SENSOR    GÜN         ORTA_TEMP  PM2.5_MAKS  SAAT>35  READINGS")
    for sensor, day, tavg, pmax, hours, n in rows:
        print(f"  {sensor:<9} {day}  {tavg:>9}  {pmax:>10}  {hours:>7}  {n:>8}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
