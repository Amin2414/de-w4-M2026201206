#!/usr/bin/env bash
# Airflow statusu: DAG siyahısı + backfill run-ları (ekran görüntüsü üçün kompakt).
#   wsl -d Ubuntu -u root -- bash /mnt/c/.../scripts/airflow_status.sh
source /root/airflow_env.sh

echo "== DAG-lar =="
airflow dags list | cut -c1-108 | head -4
echo
echo "== week4_M2026201206 run-ları (2026-11-01 … 2026-11-07) =="
airflow dags list-runs week4_M2026201206 \
    | awk -F'|' '/^=/ {next} NF>2 { printf "%-20s|%-41s|%s\n", $1, $2, $3 }'
