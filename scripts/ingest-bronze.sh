#!/usr/bin/env bash
# Ingère une livraison dans la couche Bronze (Parquet partitionné) avec Spark sur YARN.
# Usage : scripts/ingest-bronze.sh J1 [AAAA-MM-JJ]     (date d'ingestion : aujourd'hui par défaut)
set -euo pipefail
cd "$(dirname "$0")/.."
LIVRAISON="${1:?Usage : scripts/ingest-bronze.sh J1|J2|J3 [AAAA-MM-JJ]}"
DATE="${2:-$(date +%F)}"
scripts/submit.sh /opt/project/src/bronze_ingest.py --livraison "$LIVRAISON" --ingestion-date "$DATE" 2>&1 \
  | grep -E "^BRONZE|^jeu|^commandes|^produits|^clients|^logs_web|^CONTROLE|Error|Exception"