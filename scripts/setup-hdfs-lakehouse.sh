#!/usr/bin/env bash
# Lot 2 : Crée l'arborescence Lakehouse HDFS, applique les droits d'accès et les quotas.
# Idempotent : peut être exécuté plusieurs fois sans erreur.
# Usage : scripts/setup-hdfs-lakehouse.sh
set -euo pipefail
cd "$(dirname "$0")/.."

H="docker compose exec -T namenode hdfs"

echo "=== 1. Création de l'arborescence HDFS ==="
$H dfs -mkdir -p /data/bronze /data/silver /data/gold /data/rejects /data/gold/audit_runs

echo "=== 2. Application des propriétaires et droits d'accès ==="
$H dfs -chown -R hadoop /data/bronze /data/silver /data/gold /data/rejects
$H dfs -chmod 750 /data/bronze
$H dfs -chmod 750 /data/silver
$H dfs -chmod 750 /data/rejects
$H dfs -chmod 755 /data/gold
$H dfs -chmod 755 /data/gold/audit_runs

echo "=== 3. Application des quotas HDFS (fichiers/dossiers + espace avec réplication) ==="
$H dfsadmin -setQuota 5000 /data/bronze
$H dfsadmin -setSpaceQuota 4g /data/bronze

$H dfsadmin -setQuota 5000 /data/silver
$H dfsadmin -setSpaceQuota 4g /data/silver

$H dfsadmin -setQuota 3000 /data/gold
$H dfsadmin -setSpaceQuota 2g /data/gold

$H dfsadmin -setQuota 2000 /data/rejects
$H dfsadmin -setSpaceQuota 1g /data/rejects

echo "=== 4. Vérification des droits et quotas ==="
$H dfs -ls /data
$H dfs -count -q -h -v /data/bronze /data/silver /data/gold /data/rejects
