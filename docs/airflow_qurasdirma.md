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

```bash
sudo apt update && sudo apt install -y python3-venv python3-pip
python3 -m venv ~/airflow-venv
source ~/airflow-venv/bin/activate
pip install "apache-airflow==3.4.1" pandas duckdb pyarrow requests

export AIRFLOW_HOME=~/airflow
airflow db migrate
```

İstifadəçi yaratmaq (Airflow 3 sadə auth):

```bash
airflow users create --username admin --firstname Amin --lastname Ismayilov \
  --role Admin --email a1000.ism@gmail.com --password admin
```

## 3. DAG-ın qoşulması və işə salınması

```bash
export W4_PROJECT_DIR=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206
export AIRFLOW__CORE__DAGS_FOLDER=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/dags

airflow dags list | grep week4
airflow backfill create --dag-id week4_M2026201206 \
    --from-date 2026-11-01 --to-date 2026-11-07

airflow standalone          # scheduler + api-server + triggerer (http://localhost:8080)
```

UI: <http://localhost:8080> → DAG `week4_M2026201206` → Graph / Runs / task log.

## 4. API serveri harada işləyir?

Mock API həm Windows-da (`python mock_api_w4.py 2026201206`), həm də WSL içində
(`python3 mock_api_w4.py 2026201206`) işləyə bilər. WSL-dən Windows-un `localhost`-una
müraciət həmişə işləmədiyi üçün backfill zamanı API **WSL içində** qaldırılıb.

## Alternativ: Docker

Docker Desktop da işləyər (`docker compose` ilə rəsmi `apache/airflow` image), lakin
Docker Desktop-un özü WSL2 və ya Hyper-V tələb edir — yəni WSL2 addımı yenə lazımdır.
Ona görə birbaşa WSL2 seçildi (daha yüngül: ~500 MB vs ~2 GB).
