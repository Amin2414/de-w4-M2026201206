# Qərar jurnalı — həftə 4

Hər qərar üçün: seçilən variant, **rədd edilən alternativ** və səbəb.
Rəqəmlər `logs/pipeline.log` faylından götürülüb.

---

## 1. Retry siyasəti: 6 cəhd, 1→16 saniyə tavan, Retry-After + jitter

**Seçildi.** `W4_MAX_TRIES=6`, `backoff = min(16, 1 × 2^(cəhd-1))`, üstünə
`uniform(0, 1)` jitter; 429 cavabında `Retry-After` başlığı hesablanmış gecikmədən
üstün tutulur.

**Rədd edildi: 3 cəhd (klassik nümunə) və ya tavansız 2^n.**
API-nin xəta ehtimalı mənim ID-imdə 0.21-dir, yəni hər sorğu ~21 % ehtimalla düşür.
3 cəhdlə bir səhifənin tamamilə alınmaması ehtimalı `0.21³ ≈ 0.9 %`-dir; gündə 7
sorğu × 7 gün = 49 sorğuda bu, təxminən hər 2-ci backfill-də bir uğursuzluq deməkdir.
6 cəhdlə ehtimal `0.21⁶ ≈ 0.0086 %`-ə düşür. Tavansız 2^n isə 6-cı cəhddə 32 saniyə
gözləmə yaradır və Airflow task-ını vaxtından çox saxlayır — 16 saniyə tavan kifayətdir,
çünki 429 üçün serverin özü `Retry-After: 2` verir.

**Nəticə (logdan).** 15 run-da 125 sorğunun 20-si 429/503 olub (8×429, 12×503),
hamısı təkrar cəhdlə düzəlib; ən uzun tək gözləmə **2.95 san** (2026-11-02),
105 səhifənin hamısı 200 ilə alınıb, heç bir səhifə itməyib.

---

## 2. İdempotentlik: `INSERT … ON CONFLICT (sensor, day) DO UPDATE`

**Seçildi.** `gold_sensor_day` cədvəlində `PRIMARY KEY (sensor, day)`, yazma
`ON CONFLICT … DO UPDATE` ilə. Eyni günü 10 dəfə işə salmaq eyni nəticəni verir,
`loaded_at` yenilənir.

**Rədd edildi: `DELETE FROM gold WHERE day = :d; INSERT …` (delete + insert).**
Bu da idempotentdir, amma iki ayrı əməliyyatdır: aralarında pipeline düşsə, gün
cədvəldən tamamilə yox olur (yarımqıç vəziyyət). Upsert tək atomik əməliyyatdır və
mövcud sətri "yox → yenidən yarat" etmədən yerində yeniləyir. Tranzaksiya ilə
delete+insert düzəldilə bilər, lakin o zaman `loaded_at` auditini itiririk.

**Rədd edildi: append (`INSERT INTO` sadə).** İki run = ikiqat data; tapşırığın
mərkəzi tələbi məhz bunun olmamasıdır.

**Sübut.** `python -m src.pipeline 2026-11-01 --repeat 2` → logda
`LOAD before_day=5 after_day=5`, `before_total=5 after_total=5`; ekran görüntüsü
`screenshots/05_idempotentlik.png`. Airflow backfill zamanı 11-01 üçüncü dəfə
emal olunub — `COUNT(*)` yenə 5 qalıb (35 sətir / 7 gün).

---

## 3. Partisiyalama: gün üzrə qovluq (bronze) və `day=` partisiyası (silver)

**Seçildi.** Bronze: `data/bronze/<gün>/page_<n>.json`, hər run partisiyanı
`shutil.rmtree` + yenidən yazma ilə əvəz edir. Silver:
`data/silver/day=<gün>/readings.parquet`. Yəni **tarix partisiyası** modeli.

**Rədd edildi: tək böyüyən fayl** (`bronze/all.jsonl`, append). Bir günü yenidən
çəkmək üçün faylı süzmək lazım gəlir, köhnə səhifələr faylda qalır və "bronze
hansı run-a aiddir?" sualı cavabsız qalır. Partisiya modelində isə hər günün xam
datası ayrı qovluqdadır: `rm -rf data/bronze/2026-11-03` kifayətdir.

**Rədd edildi: watermark ilə inkremental.** API-də `updated_at` yoxdur — datanın
dəyişib-dəyişmədiyini bilmək mümkün deyil; watermark yalançı "hər şey köhnədir"
nəticəsi verərdi. Ona görə gün = təbii partisiya açarı seçildi.

---

## 4. Səhifələmə: offset/page, səhifə tam dolmayanda dayan

**Seçildi.** `?page=N&per_page=20`; generator `len(items) < per_page` olanda dayanır.
5 sensor × 24 saat = 120 sətir → 6 tam səhifə + 1 boş yoxlama = 7 sorğu.

**Rədd edildi: cursor (`?after=…`).** Mock API `next_cursor` qaytarmır; mövcud
olmayan funksionallığı uydurmaq əvəzinə real API-lə işləyən offset modeli seçildi.
Offset modelinin məlum riski (data dəyişəndə sətir buraxmaq) burada aktual deyil:
günün datası deterministikdir (`Random("ID-gün")`), yəni səhifələr arasında data
dəyişmir.

**Rədd edildi: hər dəfə boş səhifəyə qədər getmək.** `per_page`-i dəyişəndə
artıq-boş sorğu sayı artır; "tam dolmayan səhifə" qaydası bir sorğu qənaət edir.

---

## 5. Airflow: `@daily` + `catchup`, DAG adı `week4_M2026201206`

**Seçildi.** `schedule="@daily"`, `start_date=2026-11-01`, `catchup=True`,
`max_active_runs=1`, `default_args={"retries": 2, "retry_delay": 30s}`.
Backfill: `airflow backfill create --from-date 2026-11-01 --to-date 2026-11-07`.
Task daxilində `datetime.now()` yox, `ds` istifadə olunur — əks halda backfill
bugünkü datanı yazıb keçmiş günləri boş qoyardı.

**Rədd edildi: cron + xarici skript.** Cron yalnız "saat 02:00-da başlat" deyir;
xəta olanda nə etmək, hansı addımın nədən asılı olduğu, keçmiş günün yenidən
emalı cron-un işi deyil.

**Rədd edildi: `catchup=False` + əl ilə 7 dəfə trigger.** Backfill-in mahiyyəti
məhz keçmiş intervalların avtomatik yaradılmasıdır; 7 əl triggeri tarixçəni
"run" kimi deyil, "təsadüfi işə salmalar" kimi göstərir.

**Əlavə qərar: `end_date=2026-11-07 23:59:59`.** `catchup=True` və açıq `end_date`
olmadan DAG-ı aktivləşdirmək 2026-11-01-dən bu günə qədər **46 run** yaradır
(sınaqda məhz belə oldu: 30 run icra olundu, sonra dayandırıldı). Tapşırığın
pəncərəsi 7 gündür, ona görə pəncərə `end_date` ilə bağlandı və backfill
`airflow backfill create --from-date 2026-11-01 --to-date 2026-11-07` ilə
**açıq şəkildə** yaradıldı: 7 run, hamısı `backfill` tipli.
Rədd edildi: yalnız pəncərəsiz `catchup=True` — nəzarətsiz 46 run həm API-yə
artıq yük verir, həm də "hansı run tapşırığa aiddir?" sualını bulanıqlaşdırır.

---

## 6. Airflow-un icra mühiti: WSL2 (Linux), native Windows yox

**Seçildi.** Airflow Linux-da işləyir; bu kompüterdə WSL2 (Ubuntu) içində quraşdırılıb,
DAG `/mnt/c/.../dags` qovluğundan oxunur.

**Rədd edildi: Windows-da `pip install apache-airflow`.** `import airflow` işləyir,
lakin `airflow version` dərhal `ModuleNotFoundError: No module named 'fcntl'` verir;
Airflow 3-ün task icraçısı (`airflow/sdk/execution_time/supervisor.py`) `os.fork()`
istifadə edir, Windows-da bu yoxdur. Yəni native quraşdırma "görünür işləyir, amma
task icra etmir" vəziyyəti yaradır — bu, ən pis variantdır (səssiz səhv).
Docker Desktop da alternativ idi, amma WSL2 onsuz da tələb olunur və WSL2 daha
yüngüldür (Docker Desktop ~2 GB, WSL2 ~500 MB).

---

## 7. DuckDB — PostgreSQL əvəzinə

**Seçildi.** `data/gold.duckdb`, fayl bazası; `ON CONFLICT` dəstəklənir, server
qaldırmaq lazım deyil, repo-nu klonlayan müəllim bir komanda ilə işə sala bilər.

**Rədd edildi: PostgreSQL.** Tapşırıq üç bazadan birini seçməyə icazə verir
("PostgreSQL, DuckDB və ya SQLite"). Postgres server, istifadəçi və parol tələb edir
— yəni sirlərin idarəsi problemi əlavə olunur; 35 sətirlik aqreqat üçün bu, artıq
mürəkkəblikdir.

**Rədd edildi: SQLite.** `ON CONFLICT … DO UPDATE` var, amma Parquet-i birbaşa
`read_parquet()` ilə oxuya bilmir — silver faylını pandas ilə yükləmək lazım gələrdi;
DuckDB həm Parquet oxuyur, həm də analitik SQL-i sürətli icra edir.

---

## 8. Timeout: 5 saniyə (dərslikdəki 30 yox)

**Seçildi.** `W4_TIMEOUT=5`. API lokal serverdir, cavab vaxtı ~7 ms-dir; 5 saniyə
"asılmış" sorğunu 4 dəfə tez aşkarlayır və backfill-i sürətləndirir.

**Rədd edildi: 30 saniyə (dərslik nümunəsi).** Xarici API üçün məntiqlidir, amma
lokal mock serverdə 30 saniyə gözləmək yalnız itirilmiş vaxtdır: server cavab
vermirsə, 5 saniyədən sonra da vermir.

---

## 9. Loglama: tək `logs/pipeline.log` (append), həm CLI, həm Airflow

**Seçildi.** Bütün run-lar (əl ilə və Airflow task-ları) eyni fayla yazır; hər günün
sonunda `METRIKA …` sətri düşür, `scripts/report_stats.py` hesabat rəqəmlərini məhz
bu sətirlərdən hesablayır.

**Rədd edildi: hər run üçün ayrı fayl** (`runs/2026-11-01T09-11.log`). Hesabat üçün
"cəmi neçə 429 oldu?" sualına cavab vermək üçün onlarla faylı birləşdirmək lazım
gələrdi; tək fayl `grep`/`Select-String` ilə birbaşa cavab verir. Faylın ölçüsü
15 run və 223 sətir üçün ~28 KB-dır — problem deyil.

**Rədd edildi: `print`.** Səviyyə, vaxt və mənbə olmur; task logunda hansı sətrin
hansı run-a aid olduğu bilinmir.

---

## 10. Hər Airflow task-ı öz `setup_logging()` çağırışını edir

**Seçildi.** `extract`, `transform` və `load` task-larının hər biri
`setup_logging(settings)` çağırır. Səbəb: Airflow hər task-ı **ayrı prosesdə**
icra edir, yəni `pipeline.py`-də bir dəfə konfiqurasiya etmək kifayət etmir.
İlk sınaqda yalnız `extract`-da çağırılmışdı və nəticə göz qabağında idi:
`logs/pipeline.log` faylında `EXTRACT` sətirləri var, `TRANSFORM`/`LOAD` sətirləri
isə yox — onlar yalnız task-ın öz stdout-una düşürdü.

**Rədd edildi: yalnız Airflow-un task loqu ilə kifayətlənmək.** Airflow 3 task
loqlarını JSON sətirləri kimi yazır (`{"timestamp":…,"event":…}`); hesabat
rəqəmlərini çıxarmaq və `grep` etmək üçün əlverişsizdir. Tək `pipeline.log`
həm CLI, həm Airflow run-ları üçün eyni formatı saxlayır.

