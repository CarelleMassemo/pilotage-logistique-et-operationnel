#!/usr/bin/env bash
# Prépare HDFS : attend que le cluster soit prêt et crée l'arborescence. Idempotent.
set -euo pipefail
cd "$(dirname "$0")/.."
H="docker compose exec -T namenode hdfs"

echo "Attente de HDFS (sortie du safe mode et 2 DataNodes vivants)..."
ready=0
for i in $(seq 1 60); do
  if $H dfsadmin -safemode get 2>/dev/null | grep -q "OFF" \
     && [ "$($H dfsadmin -report 2>/dev/null | grep -c '^Name:')" -ge 2 ]; then
    ready=1; break
  fi
  sleep 3
done
if [ "$ready" -ne 1 ]; then
  echo "ERREUR : HDFS n'est pas prêt après 3 minutes. Voir : docker compose logs namenode --tail 30" >&2
  exit 1
fi

echo "Création de l'arborescence HDFS..."
$H dfs -mkdir -p /data/landing /data/bronze /data/silver /data/gold /data/rejects /data/checkpoints /spark-logs
echo "HDFS prêt."
