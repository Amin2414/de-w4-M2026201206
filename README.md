# de-w4-M2026201206 — Etibarsız API-dən idempotent pipeline

**Amin İsmayılov** · ID **M2026201206** · qrup **M656a2** · AzTU, Python ilə Data Mühəndisliyi (magistr)
Həftə 4 fərdi tapşırığı: ETL/ELT, retry/backoff, idempotentlik və Apache Airflow.

Repo: <https://github.com/Amin2414/de-w4-M2026201206>

## Fərdi API (mənim ID-im)

`python mock_api_w4.py 2026201206` → `http://localhost:8000/v1/readings`

| Parametr | Dəyər | Haradan |
|---|---|---|
| Şəhər | **Quba** | `Random(2026201206).choice(...)` |
| Sensorlar | **5** — `S22-1 … S22-5` | `3 + ID % 4` |
| Xəta ehtimalı | **0.21** (7 % → 429, 14 % → 503) | `0.15 + ID % 10 / 100` |
| Bir günün datası | **120 sətir** = 5 sensor × 24 saat | |
| Səhifə sayı | **6 tam səhifə** (`per_page=20`) + 1 boş yoxlama | |

## Arxitektura (medallion)

```
mock API ──extract──► data/bronze/<gün>/page_<n>.json   (xam JSON, dəyişməz)
                          │
                     transform  (tiplər, dublikat, validasiya)
                          ▼
             data/silver/day=<gün>/readings.parquet     (120 sətir)
                          │
                        load  (INSERT … ON CONFLICT (sensor, day) DO UPDATE)
                          ▼
              data/gold.duckdb :: gold_sensor_day       (5 sətir/gün)
```

| Qat | Nə var | Niyə |
|---|---|---|
| **Bronze** | API cavabı olduğu kimi, gün üzrə qovluq | Transform-da səhv olsa API-yə yenidən müraciət etmədən yenidən qurulur |
| **Silver** | Parquet, düzgün tiplər, dublikat silinmiş | Sürətli, sxemli, təkrar oxuna bilən |
| **Gold** | Gün × sensor aqreqatı, `(sensor, day)` açarı | Hesabata hazır; upsert idempotentliyi təmin edir |

## Quraşdırma və işə salma

```powershell
python -m pip install -r requirements.txt
python mock_api_w4.py 2026201206          # ayrı terminalda — API serveri
python -m src.pipeline 2026-11-01         # bir günü emal et
python -m src.pipeline 2026-11-01 --days 7        # 7 gün (11-01 … 11-07)
python -m src.pipeline 2026-11-01 --repeat 2      # idempotentlik sübutu
python scripts/report_stats.py            # REPORT.md rəqəmləri logdan
python scripts/export_gold.py             # gold → CSV + top cədvəl
```

Bütün parametrlər mühit dəyişənlərindən oxunur (`src/config.py`): `W4_API_URL`,
`W4_TIMEOUT`, `W4_MAX_TRIES`, `W4_PAGE_SIZE`, `W4_BACKOFF_BASE`, `W4_BACKOFF_CAP`,
`W4_JITTER`, `W4_DB_PATH`, `W4_DATA_DIR`. Müdafiədə retry parametrini dəyişmək üçün
kodu redaktə etmək lazım deyil:

```powershell
$env:W4_MAX_TRIES = "3"; $env:W4_TIMEOUT = "2"; python -m src.pipeline 2026-11-02
```

## Airflow

DAG: `dags/week4_M2026201206.py` → `week4_M2026201206` (`@daily`, `catchup`,
`start_date=2026-11-01`, `end_date=2026-11-07`, TaskFlow, `retries=2`, `ds` istifadə olunur).
Backfill:

```bash
airflow backfill create --dag-id week4_M2026201206 --from-date 2026-11-01 --to-date 2026-11-07
```

Airflow bu maşında **WSL2 (Ubuntu)** içində işləyir — native Windows-da `fcntl`/`os.fork()`
olmadığı üçün task icra etmir (`DECISIONS.md` §6). Quraşdırma addımları:
[`docs/airflow_qurasdirma.md`](docs/airflow_qurasdirma.md), avtomatik skriptlər:
`scripts/wsl_airflow_setup.sh`, `scripts/wsl_backfill.sh`,
`scripts/airflow_status.sh`, `scripts/airflow_task_status.sh`.

## Nəticələr (qısa)

| | |
|---|---|
| Backfill dövrü | 2026-11-01 … 2026-11-07 (7 gün) |
| İcra (run) sayı | **15** = 8 CLI + 7 Airflow backfill |
| Cəmi HTTP sorğu | **125** (105×200, 8×429, 12×503) |
| Təkrar cəhd | **20**; ən uzun gözləmə **2.95 san** (2026-11-02) |
| Gold sətir | **35** = 7 gün × 5 sensor |
| PM2.5 həddini (>35) ən çox aşan | **S22-2 / 2026-11-01** — 11 saat (maks 55.6) |
| İdempotentlik | eyni gün 2 dəfə → `COUNT(*)` **5 → 5** |
| Ətraflı rəqəmlər | [`REPORT.md`](REPORT.md) — mənbə: [`logs/pipeline.log`](logs/pipeline.log) |

## Fayl strukturu

```
src/config.py          konfiqurasiya (mühit dəyişənləri)
src/http_client.py     timeout, status kodları, Retry-After, backoff + jitter
src/extract.py         səhifələmə generatoru, bronze yazısı
src/transform.py       silver Parquet, validasiya
src/load.py            DuckDB, ON CONFLICT upsert
src/pipeline.py        run(day) + CLI
src/metrics.py         sorğu sayğacları (METRIKA log sətri)
dags/week4_M2026201206.py   Airflow DAG
scripts/               hesabat (report_stats.py, metrika_rows.py), gold export (export_gold.py),
                       selftest.py, retry_tenacity.py, capture_shots.ps1, WSL/Airflow skriptləri
logs/pipeline.log      sübut: bütün run-ların logu
reports/               ölçmə nəticələri (logdan generasiya olunur)
screenshots/           ekran görüntüləri
DECISIONS.md           qərar jurnalı (rədd edilən alternativlərlə)
REPORT.md              hesabat
AI_USAGE.md            süni intellektdən istifadə
```

## Sənədlər

- [`REPORT.md`](REPORT.md) — hesabat və rəqəmlər
- [`DECISIONS.md`](DECISIONS.md) — qərar jurnalı
- [`AI_USAGE.md`](AI_USAGE.md) — AI-dan istifadə
- [`docs/airflow_qurasdirma.md`](docs/airflow_qurasdirma.md) — Airflow quraşdırma
