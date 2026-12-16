# Airflow-un bu kompüterdə qurulması

Airflow **Linux** üçün yazılıb: `fcntl`, `os.fork()` və POSIX siqnallarından istifadə edir.
Windows-da `pip install apache-airflow` "keçir", amma `airflow version` dərhal
`ModuleNotFoundError: No module named 'fcntl'` verir — task icraçısı
(`airflow/sdk/execution_time/supervisor.py`) `os.fork()` çağırır. Ona görə Airflow
**WSL2 (Ubuntu)** içində qurulub, DAG isə Windows qovluğundan oxunur.

## 1. WSL2-nin aktivləşdirilməsi (bir dəfə, administrator)

```powershell
# Administrator PowerShell-də:
wsl --install -d Ubuntu
# sonra kompüteri yenidən başlatmaq lazımdır
```

Yoxlama:

```powershell
wsl -d Ubuntu -- python3 --version
```

## 2. Airflow-un qurulması (WSL daxilində)

Bu maşında Ubuntu 26.04-ün default Python-u 3.14 idi; Airflow 3.4.1 isə Python 3.12
tələb edir. `apt` bu şəbəkədə IPv6 səbəbilə ilişib qaldığı üçün ayrı Python `uv` ilə
gətirildi:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="/root/.local/bin:$PATH"
uv python install 3.12
uv venv --python 3.12 /root/airflow-venv
uv pip install --python /root/airflow-venv/bin/python \
    "apache-airflow==3.4.1" pandas pyarrow duckdb requests

export AIRFLOW_HOME=/root/airflow
export AIRFLOW__CORE__DAGS_FOLDER=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
/root/airflow-venv/bin/airflow db migrate
```

Avtomatik variant: `scripts/wsl_airflow_setup.sh`.

İstifadəçi yaratmaq (Airflow 3 sadə auth):

```bash
/root/airflow-venv/bin/airflow users create --username admin --firstname Amin \
  --lastname Ismayilov --role Admin --email a1000.ism@gmail.com --password <gizli>
```

Bütün mühit dəyişənləri (AIRFLOW_HOME, DAGS_FOLDER, W4_*) `/root/airflow_env.sh`-də
saxlanılır; CLI əmrlərindən əvvəl `source /root/airflow_env.sh` edilir.

## 3. DAG-ın qoşulması və işə salınması

DAG-ın `end_date=2026-11-07 23:59:59` pəncərəsi var: `catchup=True` ilə açıq `end_date`
olmadan DAG-ı aktivləşdirmək 2026-11-01-dən bu günə qədər ~46 run yaradırdı.
Pəncərə bağlandıqdan sonra backfill açıq şəkildə yaradılır:

```bash
source /root/airflow_env.sh
airflow dags list | grep week4
airflow backfill create --dag-id week4_M2026201206 \
    --from-date 2026-11-01 --to-date 2026-11-07 --max-active-runs 1

setsid nohup airflow standalone > /tmp/af.log 2>&1 &   # http://localhost:8080
```

Status yoxlaması (UI-sız):

```bash
bash scripts/airflow_status.sh        # DAG siyahısı + 7 backfill run-ı
bash scripts/airflow_task_status.sh   # bir run-ın task statusları + log sətirləri
```

Qeyd: Airflow 3.4.1-də `airflow backfill create` bəzən `database is locked` verir —
5 cəhdli dövrə (`scripts/wsl_backfill.sh` və ya əl ilə təkrar) ilə keçir.
UI: <http://localhost:8080> → DAG `week4_M2026201206` → Graph / Runs / task log.

## 4. API serveri harada işləyir?

Mock API həm Windows-da (`python mock_api_w4.py 2026201206`), həm də WSL içində
(`python3 mock_api_w4.py 2026201206`) işləyə bilər. WSL-dən Windows-un `localhost`-una
müraciət həmişə işləmədiyi üçün backfill zamanı API **WSL içində** qaldırılıb.

## Alternativ: Docker

Docker Desktop da işləyər (`docker compose` ilə rəsmi `apache/airflow` image), lakin
Docker Desktop-un özü WSL2 və ya Hyper-V tələb edir — yəni WSL2 addımı yenə lazımdır.
Ona görə birbaşa WSL2 seçildi (daha yüngül: ~500 MB vs ~2 GB).
