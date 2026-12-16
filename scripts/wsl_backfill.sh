#!/usr/bin/env bash
# Backfill: 2026-11-01 … 2026-11-07 (7 gün) — WSL içində işlədilir.
#
#   wsl -d Ubuntu -u root -- bash /mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206/scripts/wsl_backfill.sh
#
set -euo pipefail

PROJECT=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206
export AIRFLOW_HOME=/root/airflow
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export W4_PROJECT_DIR="$PROJECT"
export W4_API_URL="http://localhost:8000/v1/readings"

# shellcheck disable=SC1091
source /root/airflow-venv/bin/activate

# 1) Mock API WSL içində qalksın (Windows-dakı ilə toqquşmasın deyə əvvəl yoxlayırıq)
if ! curl -s -o /dev/null -m 2 "$W4_API_URL?date=2026-11-01&page=1&per_page=1"; then
    echo "API işləmir — başladılır..."
    nohup python3 "$PROJECT/mock_api_w4.py" 2026201206 > /tmp/mock_api.log 2>&1 &
    sleep 3
fi

# 2) DAG-ı aktivləşdir (paused DAG backfill-i bloklaya bilər)
airflow dags unpause week4_M2026201206

# 3) Backfill
airflow backfill create \
    --dag-id week4_M2026201206 \
    --from-date 2026-11-01 \
    --to-date 2026-11-07 \
    --max-active-runs 1

echo "Backfill yaradıldı. Status:"
airflow backfill list --dag-id week4_M2026201206 || true
