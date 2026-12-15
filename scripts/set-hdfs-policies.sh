#!/usr/bin/env bash
# Droits d'accès et quotas HDFS (lot 2). Idempotent : peut être relancé à volonté.
set -euo pipefail
cd "$(dirname "$0")/.."
H="docker compose exec -T namenode hdfs"

echo "Droits d'accès..."
# landing, bronze, silver, rejects : écriture réservée au propriétaire (le compte des pipelines), lecture au groupe
for d in /data/landing /data/bronze /data/silver /data/rejects; do $H dfs -chmod 750 "$d"; done
$H dfs -chmod 755 /data/gold          # gold : lisible par les utilisateurs d'analyse
$H dfs -chmod 700 /data/checkpoints   # état du streaming : propriétaire seul
$H dfs -chmod 1777 /spark-logs        # journaux Spark : tout le monde écrit, seul le propriétaire d'un fichier le supprime

echo "Quotas (espace avec réplication, nombre de fichiers et dossiers)..."
quota() { $H dfsadmin -setSpaceQuota "$2" "$1"; $H dfsadmin -setQuota "$3" "$1"; }
quota /data/landing     8g 20000
quota /data/bronze      8g 20000
quota /data/silver      8g 20000
quota /data/gold        2g  5000
quota /data/rejects     1g  5000
quota /data/checkpoints 1g  5000
quota /spark-logs       2g 20000

$H dfs -count -q -h /data/landing /data/bronze /data/silver /data/gold /data/rejects /data/checkpoints /spark-logs