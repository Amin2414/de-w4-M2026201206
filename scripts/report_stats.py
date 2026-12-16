"""logs/pipeline.log faylından hesabat rəqəmlərini çıxarır.

İstifadə:
    python scripts/report_stats.py

Çıxış:
    - ekrana cədvəl (ekran görüntüsü üçün)
    - reports/backfill_summary.md (REPORT.md rəqəmlərinin mənbəyi)
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))

from src.config import Settings  # noqa: E402
from src.load import connect_readonly  # noqa: E402

METRIKA = re.compile(r"METRIKA day=(?P<day>[\d-]+) (?P<rest>.+)$")
RUN_END = re.compile(r"RUN bitdi day=(?P<day>[\d-]+) .*duration_s=(?P<dur>[\d.]+)")


def parse_log(path: Path) -> tuple[list[dict], dict[str, float]]:
    runs: list[dict] = []
    durations: dict[str, float] = {}
    if not path.exists():
        raise SystemExit(f"Log faylı yoxdur: {path}")

    for line in path.read_text(encoding="utf-8").splitlines():
        m = METRIKA.search(line)
        if m:
            row = {"day": m.group("day")}
            for key, value in re.findall(r"(\w+)=([\d.]+)", m.group("rest")):
                row[key] = float(value) if "." in value else int(value)
            runs.append(row)
            continue
        m = RUN_END.search(line)
        if m:
            durations.setdefault(m.group("day"), float(m.group("dur")))
    return runs, durations


def sum_keys(runs: list[dict], keys: list[str]) -> dict[str, float]:
    return {k: round(sum(r.get(k, 0) for r in runs), 2) for k in keys}


def gold_facts() -> dict:
    settings = Settings.from_env()
    if not Path(settings.db_path).exists():
        return {}
    con = connect_readonly(settings)
    try:
        total = con.execute("SELECT count(*) FROM gold_sensor_day").fetchone()[0]
        days = con.execute("SELECT count(DISTINCT day) FROM gold_sensor_day").fetchone()[0]
        sensors = con.execute("SELECT count(DISTINCT sensor) FROM gold_sensor_day").fetchone()[0]
        top = con.execute(
            "SELECT sensor, day, pm25_hours_gt35, pm25_max, temp_avg_c "
            "FROM gold_sensor_day ORDER BY pm25_hours_gt35 DESC, pm25_max DESC LIMIT 5"
        ).fetchall()
        worst = con.execute(
            "SELECT sensor, day, pm25_max FROM gold_sensor_day ORDER BY pm25_max DESC LIMIT 1"
        ).fetchone()
        cold = con.execute(
            "SELECT sensor, day, temp_avg_c FROM gold_sensor_day ORDER BY temp_avg_c ASC LIMIT 1"
        ).fetchone()
    finally:
        con.close()
    return {
        "total": total, "days": days, "sensors": sensors,
        "top": top, "worst": worst, "cold": cold,
    }


def main() -> int:
    settings = Settings.from_env()
    runs, durations = parse_log(settings.log_file)
    if not runs:
        raise SystemExit("Logda METRIKA sətri yoxdur — əvvəlcə pipeline-ı işə salın.")

    keys = ["requests", "http200", "http429", "http503", "http5xx_other",
            "conn_errors", "retries", "pages", "total_wait_s", "max_wait_s"]
    totals = sum_keys(runs, keys)
    max_wait = max(r["max_wait_s"] for r in runs)
    max_wait_day = [r["day"] for r in runs if r["max_wait_s"] == max_wait][0]

    per_day: dict[str, list[dict]] = defaultdict(list)
    for r in runs:
        per_day[r["day"]].append(r)

    facts = gold_facts()

    lines: list[str] = []
    lines.append("# Backfill ölçmələri (logdan)\n")
    lines.append(f"Mənbə: `logs/pipeline.log` — {len(runs)} METRIKA sətri.\n")
    lines.append("## Günlər üzrə\n")
    lines.append("| Gün | Run | Sorğu | 200 | 429 | 503 | Təkrar | Səhifə | Ən uzun gözləmə, san |")
    lines.append("|---|---|---|---|---|---|---|---|---|")
    for day in sorted(per_day):
        rs = per_day[day]
        t = sum_keys(rs, keys)
        day_max = max(r["max_wait_s"] for r in rs)
        lines.append(
            f"| {day} | {len(rs)} | {t['requests']} | {t['http200']} | {t['http429']} | "
            f"{t['http503']} | {t['retries']} | {t['pages']} | {day_max:.2f} |"
        )
    lines.append(
        f"| **Cəmi** | **{len(runs)}** | **{totals['requests']}** | **{totals['http200']}** | "
        f"**{totals['http429']}** | **{totals['http503']}** | **{totals['retries']}** | "
        f"**{totals['pages']}** | **{max_wait:.2f}** |"
    )
    lines.append("")
    lines.append(f"- Ən uzun tək gözləmə: **{max_wait:.2f} san** ({max_wait_day})")
    lines.append(f"- Təkrar cəhdlərdə ümumi gözləmə: **{totals['total_wait_s']:.1f} san**")
    lines.append(f"- Bağlantı xətası: **{totals['conn_errors']}**, digər 5xx: **{totals['http5xx_other']}**")
    if durations:
        lines.append(
            f"- Run müddətləri: " + ", ".join(f"{d}={v:.1f}s" for d, v in sorted(durations.items()))
        )
    lines.append("")

    lines.append("## Gold cədvəli\n")
    if facts:
        lines.append(f"- Sətir sayı: **{facts['total']}** ({facts['days']} gün × {facts['sensors']} sensor)")
        lines.append("- PM2.5 həddini (>35 µq/m³) ən çox aşan sensorlar:\n")
        lines.append("| Sensor | Gün | Saat > 35 | Maks PM2.5 | Orta temp, °C |")
        lines.append("|---|---|---|---|---|")
        for sensor, day, hours, pmax, tavg in facts["top"]:
            lines.append(f"| {sensor} | {day} | {hours} | {pmax} | {tavg} |")
        lines.append("")
        w = facts["worst"]
        c = facts["cold"]
        lines.append(f"- Ən yüksək PM2.5: **{w[2]}** ({w[0]}, {w[1]})")
        lines.append(f"- Ən soyuq gün (orta temp): **{c[2]} °C** ({c[0]}, {c[1]})")
    else:
        lines.append("- Gold bazası yoxdur (data/gold.duckdb).")

    out = PROJECT_DIR / "reports" / "backfill_summary.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")

    # --- ekran üçün qısa cədvəl ---
    print("GÜN        RUN  SORĞU  200  429  503  TƏKRAR  SƏHİFƏ  MAX_GÖZLƏMƏ")
    for day in sorted(per_day):
        rs = per_day[day]
        t = sum_keys(rs, keys)
        day_max = max(r["max_wait_s"] for r in rs)
        print(f"{day}  {len(rs):>3}  {t['requests']:>5}  {t['http200']:>3}  {t['http429']:>3}  "
              f"{t['http503']:>3}  {t['retries']:>6}  {t['pages']:>7}  {day_max:>10.2f}")
    print(f"{'CƏMİ':<10}  {len(runs):>3}  {totals['requests']:>5}  {totals['http200']:>3}  "
          f"{totals['http429']:>3}  {totals['http503']:>3}  {totals['retries']:>6}  "
          f"{totals['pages']:>7}  {max_wait:>10.2f}")
    print()
    print(f"Ən uzun gözləmə      : {max_wait:.2f} san ({max_wait_day})")
    print(f"Ümumi gözləmə        : {totals['total_wait_s']:.1f} san")
    if facts:
        print(f"Gold sətir           : {facts['total']} ({facts['days']} gün x {facts['sensors']} sensor)")
        s, d, h, pmax, _ = facts["top"][0]
        print(f"PM2.5 həddi ən çox   : {s} / {d} — {h} saat (maks {pmax})")
    print(f"Hesabat              : {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
