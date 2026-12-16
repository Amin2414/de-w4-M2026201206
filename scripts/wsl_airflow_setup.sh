#!/usr/bin/env bash
# WSL (Ubuntu) içində Airflow-un quraşdırılması — bir dəfə işlədilir.
#
# Ubuntu 26.04 default Python 3.14 gətirir; Airflow 3.4.1 üçün Python 3.12
# lazımdır, ona görə `uv` ilə ayrı Python quraşdırılır. `apt` istifadə olunmur
# (bu şəbəkədə IPv6 səbəbindən ilişib qalır) — uv öz Python-unu gətirir.
#
#   wsl -d Ubuntu -u root -- bash /mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/scripts/wsl_airflow_setup.sh
#
set -euo pipefail

PROJECT=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206
export AIRFLOW_HOME=/root/airflow
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

echo "== uv =="
if ! command -v uv >/dev/null 2>&1 && [ ! -x /root/.local/bin/uv ]; then
    curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="/root/.local/bin:$PATH"
uv --version

echo "== python 3.12 =="
uv python install 3.12
uv venv --python 3.12 /root/airflow-venv

echo "== paketlər =="
uv pip install --python /root/airflow-venv/bin/python \
    "apache-airflow==3.4.1" pandas pyarrow duckdb requests

echo "== db migrate =="
/root/airflow-venv/bin/airflow db migrate

echo "== hazır =="
/root/airflow-venv/bin/airflow version
echo "AIRFLOW_HOME=$AIRFLOW_HOME"
echo "DAGS_FOLDER=$AIRFLOW__CORE__DAGS_FOLDER"
