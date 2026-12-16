# Süni intellektdən istifadə — həftə 4

Alət: **OpenCode** (terminal agenti) + **DeepSeek V4.1 Flash** modeli, 2026-12-16.

## Nə üçün istifadə olundu

| Sahə | AI nə etdi | Mən nə etdim |
|---|---|---|
| API-nin kəşfi | `mock_api_w4.py` kodunu oxuyub ID-dən şəhər, sensor sayı və xəta ehtimalını hesabladı (`Quba`, 5 sensor, 0.21) | Rəqəmləri serverin öz çıxışı ilə yoxladım |
| Retry/backoff | `src/http_client.py` skeleti: status koduna görə budaqlanma, `Retry-After`, jitter | Parametrləri (6 cəhd, 16 san tavan) özüm seçdim və səbəbini `DECISIONS.md`-də yazdım |
| Transform/validasiya | pandas ilə tip çevirmə və yoxlama funksiyaları | Hansı yoxlamaların vacib olduğunu (24 saat, mənfi pm25) müəyyən etdim |
| Load | DuckDB `INSERT … ON CONFLICT` SQL-i | `PRIMARY KEY (sensor, day)` seçimi və idempotentlik sübutu mənim |
| DAG | TaskFlow DAG skeleti, `ds` istifadəsi | `catchup`, `retries`, backfill pəncərəsi qərarları |
| Hesabat | `scripts/report_stats.py` — logu parse edib cədvəl qurur | Rəqəmləri logla əl ilə tutuşdurdum |

## Nə üçün istifadə olunmadı

- **Rəqəmlər uydurulmayıb.** `REPORT.md`-dəki hər rəqəm `logs/pipeline.log` faylındadır
  və `scripts/report_stats.py` ilə yenidən hesablana bilər.
- **Ekran görüntüləri** real terminaldan / Airflow UI-dan çəkilib.
- **Şifrə, token, `.env`** heç bir fayla yazılmayıb; repo-da sirr yoxdur.

## Müdafiəyə hazırlıq

Kodun hər sətrini izah edə bilirəm: `http_client.get_json` dövrü, `iter_pages`
generatoru, `validate()` yoxlamaları, `UPSERT` SQL-i, DAG-ın `extract → transform →
load` asılılığı. Müəllim retry parametrini dəyişsə (`W4_MAX_TRIES`, `W4_TIMEOUT`,
`W4_BACKOFF_BASE`) pipeline-ı yenidən işə salıb logdan nəticəni göstərə bilərəm.
