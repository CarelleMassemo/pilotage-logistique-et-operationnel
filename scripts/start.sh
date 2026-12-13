#!/usr/bin/env bash
# Démarre toute la plateforme depuis zéro (ou la remet d'aplomb) en une commande.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "Démarrage des conteneurs (le premier lancement construit l'image Spark, quelques minutes)..."
docker compose --progress=plain up -d --build
scripts/init-hdfs.sh
scripts/set-hdfs-policies.sh
scripts/load-delivery.sh J1

echo
echo "Plateforme prête :"
echo "  HDFS (NameNode)     http://localhost:9870"
echo "  YARN                http://localhost:8088"
echo "  Historique Spark    http://localhost:18080"
echo "Vérification : scripts/smoke-test.sh   |   Ingestion Bronze : scripts/ingest-bronze.sh J1"