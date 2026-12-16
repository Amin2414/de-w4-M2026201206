# Hesabat — Həftə 4: Etibarsız API-dən idempotent pipeline

**Amin İsmayılov** · ID **M2026201206** · qrup **M656a2** · AzTU, Python ilə Data Mühəndisliyi
Repo: <https://github.com/Amin2414/de-w4-M2026201206>

> Bu hesabatdakı **bütün rəqəmlər** [`logs/pipeline.log`](logs/pipeline.log) faylından
> götürülüb və `python scripts/report_stats.py` ilə istənilən vaxt yenidən hesablanır.

## 0. Bir baxışda

| | |
|---|---|
| Fərdi API | `http://localhost:8000/v1/readings` — şəhər **Quba**, **5** sensor (`S22-1…S22-5`), xəta ehtimalı **0.21** |
| Backfill dövrü | 2026-11-01 … 2026-11-07 (7 gün) |
| Gold cədvəli | `gold_sensor_day` — **35 sətir** = 7 gün × 5 sensor |
| İdempotentlik | eyni gün təkrar işə salındı → `COUNT(*)` **5 → 5** (dəyişmir) |
| İcra (run) sayı | **15** — 8 əl ilə CLI + 7 Airflow backfill |
| Cəmi HTTP sorğu | **125** |
| 429 / 503 | **8** / **12** |
| Təkrar cəhd | **20** |
| Ən uzun gözləmə | **2.95** san (2026-11-02) |
| PM2.5 həddini ən çox aşan | **S22-2 / 2026-11-01** — 11 saat (maks 55.6) |

---

## 1. API-nin kəşfi (tapşırıq 1)

Server: `python mock_api_w4.py 2026201206` → ekranda `şəhər=Quba  sensor sayı=5`.

`mock_api_w4.py` kodundan ID-yə görə hesablanan parametrlər:

| Parametr | Formula | Mənim dəyərim |
|---|---|---|
| Şəhər | `Random(ID).choice([8 şəhər])` | **Quba** |
| Sensor sayı | `3 + ID % 4` = 3 + 2 | **5** (`S22-1 … S22-5`) |
| Sensor adı | `S{ID % 97:02d}-{i}` | `S22-…` |
| Xəta ehtimalı | `0.15 + (ID % 10)/100` = 0.15 + 0.06 | **0.21** → 7 % 429, 14 % 503 |
| Bir günün datası | 5 sensor × 24 saat | **120 sətir** |
| Səhifə sayı (`per_page=20`) | ⌈120/20⌉ | **6** tam səhifə (+ 1 boş yoxlama) |

**Görülən status kodları:** `200` (uğurlu), `429` (`Retry-After: 2` başlığı ilə), `503`.
Ekran: `screenshots/02_api_server.png`, `screenshots/03_api_kesfi.png`.

Cavabın quruluşu:

```json
{"city": "Quba", "page": 1,
 "items": [{"sensor": "S22-1", "city": "Quba", "ts": "2026-11-01T00:00:00",
            "temp_c": 5.3, "pm25": 30.5}, ...]}
```

## 2. Extract (tapşırıq 2)

`src/http_client.py` + `src/extract.py`:

| Tələb | Necə həll olunub |
|---|---|
| timeout | `requests.get(..., timeout=5)` — `W4_TIMEOUT` ilə dəyişir |
| status koduna görə qərar | `400/401/403/404` → dərhal `ApiError` (təkrar mənasız); `429/5xx` → təkrar |
| eksponensial backoff + jitter | `min(16, 1 × 2^(n-1))` + `uniform(0, 1)` |
| `Retry-After` | 429 cavabında başlıqdakı dəyər hesablanmış gecikmədən üstün tutulur |
| səhifələmə | `iter_pages()` generatoru — `len(items) < per_page` olanda dayanır |
| bronze | xam cavab `data/bronze/<gün>/page_<n>.json`, partisiya hər run-da əvəz olunur |

Log nümunəsi (real):

```
2026-12-16 09:16:13 WARNING w4.http      HTTP day=2026-11-04 page=5 attempt=1/6 status=503 retry_after=- wait_s=1.61
2026-12-16 09:16:17 WARNING w4.http      HTTP day=2026-11-04 page=5 attempt=2/6 status=429 retry_after=2 wait_s=2.87
2026-12-16 09:16:22 INFO    w4.extract   EXTRACT day=2026-11-04 page=5 items=20
```

## 3. Transform (tapşırıq 3)

`src/transform.py` — bronze → **silver Parquet** (`data/silver/day=<gün>/readings.parquet`):

| Addım | Nəticə |
|---|---|
| Tip çevirmə | `ts` → `datetime64`, `temp_c` / `pm25` → `float64`, `sensor` / `city` → `string` |
| Dublikatlar | `(sensor, ts)` üzrə `drop_duplicates` — API səhifələməsi üst-üstə düşsə də təkrar yoxdur |
| Validasiya | boş data, başqa gün, `temp_c ∈ [-60, 60]`, `pm25 ≥ 0`, hər sensor üçün 24 saat |

**Gold** (`src/load.py`, SQL ilə — ELT):

```sql
SELECT sensor,
       day::DATE,
       any_value(city),
       round(avg(temp_c), 2)                          AS temp_avg_c,
       max(pm25)                                      AS pm25_max,
       CAST(sum(CASE WHEN pm25 > 35 THEN 1 ELSE 0 END) AS INTEGER) AS pm25_hours_gt35,
       CAST(count(*) AS INTEGER)                      AS readings,
       now()                                          AS loaded_at
FROM read_parquet(?) GROUP BY sensor, day
```

Yəni hər sensor və gün üçün: **orta temperatur**, **maksimum PM2.5**, **PM2.5 > 35 olan saatların sayı**.

## 4. İdempotent load (tapşırıq 4)

`gold_sensor_day` cədvəlində `PRIMARY KEY (sensor, day)` və yazma `INSERT … ON CONFLICT DO UPDATE`.

```
2026-12-16 09:14:55 INFO w4.load LOAD day=2026-11-01 before_day=0 after_day=5 before_total=0  after_total=5
2026-12-16 09:15:10 INFO w4.load LOAD day=2026-11-01 before_day=5 after_day=5 before_total=5  after_total=5
```

İkinci run eyni günü yenidən yazdı — **`COUNT(*)` dəyişmədi (5 → 5)**.
Ekran: `screenshots/05_idempotentlik.png`. Eyni gün sonradan Airflow backfill zamanı da
təkrar emal olundu və cəmi **35 sətir** qaldı (7 gün × 5 sensor).

## 5. Airflow (tapşırıq 5)

DAG: `dags/week4_M2026201206.py` → `week4_M2026201206`

| Element | Dəyər |
|---|---|
| Task-lar | `extract → transform → load` (TaskFlow API) |
| Cədvəl | `@daily`, `catchup=True`, `start_date=2026-11-01` |
| Retry | `default_args={"retries": 2, "retry_delay": 30 s}` |
| Tarix | task daxilində `ds` (logical date) — `datetime.now()` yox |
| XCom | yalnız kiçik lüğət (fayl yolu, sətir sayı), DataFrame yox |

Backfill:

```bash
airflow backfill create --dag-id week4_M2026201206 \
    --from-date 2026-11-01 --to-date 2026-11-07 --max-active-runs 1
```

Ekranlar: `screenshots/09_airflow_dags.png`, `screenshots/12_airflow_graph.png`,
`screenshots/13_airflow_runs.png`, `screenshots/14_airflow_tasklog.png`.

## 6. Hesabat rəqəmləri (tapşırıq 6)

`python scripts/report_stats.py` (və `python scripts/metrika_rows.py`) — log 15 icradan ibarətdir:

| Gün | Run | Sorğu | 200 | 429 | 503 | Təkrar cəhd | Səhifə | Max gözləmə (san) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-11-01 | 3 | 23 | 21 | 1 | 1 | 2 | 21 | 2.82 |
| 2026-11-02 | 2 | 17 | 14 | 1 | 2 | 3 | 14 | 2.95 |
| 2026-11-03 | 2 | 15 | 14 | 0 | 1 | 1 | 14 | 1.01 |
| 2026-11-04 | 2 | 18 | 14 | 1 | 3 | 4 | 14 | 2.88 |
| 2026-11-05 | 2 | 15 | 14 | 1 | 0 | 1 | 14 | 2.12 |
| 2026-11-06 | 2 | 19 | 14 | 2 | 3 | 5 | 14 | 2.93 |
| 2026-11-07 | 2 | 18 | 14 | 2 | 2 | 4 | 14 | 2.11 |
| **Cəmi** | **15** | **125** | **105** | **8** | **12** | **20** | **105** | **2.95** |

- **Ən uzun gözləmə:** **2.95 san** — 2026-11-02, səhifə 4, `429`;
  `retry_after=2` başlığı + jitter (`2 + 0.95`).
- **Ümumi gözləmə:** 36.82 san (15 run, orta hesabla icra başına ~2.5 san).
- **Təkrar cəhdlərin payı:** 20 təkrar / 125 sorğu ≈ 16 %; heç bir səhifə 6 cəhdi
  aşmadı, 105 səhifənin hamısı `200` ilə alındı (`105 × 200`, itkisiz).
- **Gold cədvəli:** `gold_sensor_day` — **35 sətir** = 7 gün × 5 sensor.
- **PM2.5 həddini (> 35) ən çox aşan:** **S22-2 / 2026-11-01** — gün ərzində **11 saat**,
  maksimum PM2.5 **55.6**. (İkinci yer: S22-2 / 2026-11-02 — 8 saat, maks 50.9.)

Tam siyahı: `reports/backfill_summary.md`, ekranlar: `screenshots/07_log_metrika.png`,
`screenshots/08_hesabat.png`.

## 7. Maraqlı məsləhətlər (sınanıldı)

1. **`curl -i` ilə başlıqları görmək.** `curl.exe -s -D - -o NUL ".../readings?..."` →
   `HTTP/1.0 429 Too Many Requests` və `Retry-After: 2` başlığı göründü. Öyrəndim:
   429-un `Retry-After` dəyəri 2 saniyədir, yəni 429 üçün backoff-u serverin özü müəyyən edir —
   kodda məhz bu başlıq üstün tutulur (`src/http_client.py`).
2. **`tenacity` ilə müqayisə.** `scripts/retry_tenacity.py` eyni 6 səhifəni tenacity
   dekoratoru ilə oxuyur (`wait_exponential_jitter(initial=1, max=16, jitter=1)`).
   Öyrəndim: tenacity daha yığcamdır, amma `Retry-After` başlığını avtomatik nəzərə almır —
   ona görə əl ilə yazılmış `get_json()` məhz bu tapşırıq üçün daha düzgündür.
3. **Mock API kodunu oxumaq.** 30 sətirlik fayl göstərir ki, `readings(day)` deterministikdir
   (`Random("ID-gün")`), xəta isə qlobal `random.random()` ilə verilir — yəni data sabit,
   xətalar təsadüfidir. Bu, backfill-in niyə təhlükəsiz olduğunu izah edir.
4. **UI-sız test.** `airflow dags test week4_M2026201206 2026-11-03` bir run-ı terminalda
   icra edir — səhvi UI-da gözləmədən tapmaq üçün.

## 8. Ekran görüntüləri

| Fayl | Nə göstərir |
|---|---|
| `01_whoami_date_id.png` | `whoami`, tarix, ID, repo qovluğu |
| `02_api_server.png` | API serverinin çıxışı: şəhər, sensor sayı |
| `03_api_kesfi.png` | 12 sorğunun statusu, `429` başlığı (`Retry-After: 2`), JSON quruluşu |
| `04_pipeline.png` | bir günün tam emalı (extract → transform → load) |
| `05_idempotentlik.png` | eyni gün 2 dəfə → `COUNT(*)` dəyişmir |
| `06_gold_cedvel.png` | gold cədvəli: günlər və top sensorlar |
| `07_log_metrika.png` | logdakı `METRIKA` sətirləri |
| `08_hesabat.png` | `report_stats.py` çıxışı |
| `09_airflow_dags.png` | `airflow dags list` / `list-runs` — `week4_M2026201206` |
| `10_airflow_log.png` | task statusları və log sətirləri |
| `11_git_log.png` | commit tarixçəsi |
| `12_airflow_graph.png` | DAG-ın qraf görünüşü (UI) |
| `13_airflow_runs.png` | 7 uğurlu backfill run-ı (UI) |
| `14_airflow_tasklog.png` | bir taskın logu (UI) |

## 9. Təkrar yoxlama (reproduce)

```powershell
python -m pip install -r requirements.txt
python mock_api_w4.py 2026201206              # ayrı terminal
python -m src.pipeline 2026-11-01 --repeat 2  # idempotentlik
python scripts/report_stats.py                # rəqəmlər
python scripts/selftest.py                    # 8 yoxlama
```

Airflow: `docs/airflow_qurasdirma.md`.

## 10. Müdafiəyə hazır cavablar

| Sual | Cavab |
|---|---|
| Niyə 6 cəhd? | `0.21³ ≈ 0.9 %` uğursuzluq 3 cəhdlə çox yüksəkdir; `0.21⁶ ≈ 0.0086 %` qəbul ediləndir |
| Niyə jitter? | 1000 klient eyni anda "2 saniyə gözlə" desə, dalğa yenidən eyni anda gəlir; jitter dalğanı yayır |
| Niyə `ON CONFLICT`? | Tək atomik əməliyyat; delete+insert arasında düşən run günü tamamilə silir |
| Niyə `ds`? | `datetime.now()` ilə backfill bugünkü datanı yazıb keçmiş günləri boş qoyardı |
| Niyə bronze saxlanılır? | API köhnə datanı verməyə bilər; transform səhvi üçün xam data ilə yenidən qurulur |
| Retry parametrini dəyişsək? | `$env:W4_MAX_TRIES="3"; $env:W4_BACKOFF_BASE="0.5"` → kod dəyişmədən yenidən işə salınır |
