#!/usr/bin/env bash
# Bir DAG run-ının task statusları + həmin günün pipeline log sətirləri.
#   wsl -d Ubuntu -u root -- bash /mnt/c/.../scripts/airflow_task_status.sh
source /root/airflow_env.sh

RUN_ID=backfill__2026-11-04T00:00:00+00:00
PROJECT=/mnt/c/Users/Amin/Desktop/hefte4/de-w4-M2026201206

echo "== Task statusları ($RUN_ID) =="
airflow tasks states-for-dag-run week4_M2026201206 "$RUN_ID" \
    | awk -F'|' '/^=/ {next} NF>3 { printf "%-12s|%-8s|%s\n", $3, $4, $5 }'
echo
echo "== Task log faylı (load) =="
ls -1 "/root/airflow/logs/dag_id=week4_M2026201206/run_id=$RUN_ID/task_id=load"
echo
echo "== pipeline.log: yalnız 2026-11-04 (TRANSFORM / LOAD / METRIKA) =="
grep -E 'day=2026-11-04' "$PROJECT/logs/pipeline.log" \
    | grep -E 'LOAD|METRIKA|TRANSFORM .*bitdi' | cut -c1-118
