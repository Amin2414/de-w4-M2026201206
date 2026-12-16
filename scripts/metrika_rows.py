"""logs/pipeline.log-dan METRIKA sətirlərini kompakt cədvəl kimi çap edir.

Hər sətir bir icradır (run). Rəqəmlər logdan olduğu kimi götürülür.
"""
from __future__ import annotations

import io
import re
from pathlib import Path

LOG = Path(__file__).resolve().parents[1] / "logs" / "pipeline.log"

RX = re.compile(
    r"(\d\d:\d\d:\d\d).*METRIKA day=(\S+) requests=(\d+) http200=(\d+) http429=(\d+) "
    r"http503=(\d+) http5xx_other=(\d+) conn_errors=(\d+) retries=(\d+) pages=(\d+) "
    r"total_wait_s=(\S+) max_wait_s=(\S+)"
)


def main() -> None:
    rows = []
    for line in io.open(LOG, encoding="utf-8"):
        m = RX.search(line)
        if m:
            rows.append(m.groups())

    hdr = f"{'SAAT':<9}{'GÜN':<12}{'SORĞU':>6}{'200':>5}{'429':>5}{'503':>5}{'5XX':>5}{'CONN':>6}{'TƏKRAR':>8}{'SƏHİFƏ':>8}{'CƏMİ GÖZL.':>12}{'MAX GÖZL.':>11}"
    print(hdr)
    print("-" * len(hdr))
    for saat, gun, req, ok, r429, r503, r5xx, conn, retry, pages, total_w, max_w in rows:
        print(
            f"{saat:<9}{gun:<12}{int(req):>6}{int(ok):>5}{int(r429):>5}{int(r503):>5}"
            f"{int(r5xx):>5}{int(conn):>6}{int(retry):>8}{int(pages):>8}"
            f"{float(total_w):>12.2f}{float(max_w):>11.2f}"
        )
    print("-" * len(hdr))
    n = len(rows)
    sumi = [sum(int(r[i]) for r in rows) for i in range(2, 10)]
    total_w = sum(float(r[10]) for r in rows)
    max_w = max(float(r[11]) for r in rows)
    print(
        f"{'CƏMİ':<9}{f'{n} run':<12}{sumi[0]:>6}{sumi[1]:>5}{sumi[2]:>5}{sumi[3]:>5}"
        f"{sumi[4]:>5}{sumi[5]:>6}{sumi[6]:>8}{sumi[7]:>8}{total_w:>12.2f}{max_w:>11.2f}"
    )


if __name__ == "__main__":
    main()
