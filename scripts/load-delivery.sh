#!/usr/bin/env bash
# Charge une livraison (J1, J2 ou J3) dans la zone d'atterrissage HDFS : /data/landing/<jeu>/<livraison>/
# Usage : scripts/load-delivery.sh [livraison] [dossier source vu depuis le conteneur]
#   scripts/load-delivery.sh                                   -> J1 depuis l'échantillon du kit
#   scripts/load-delivery.sh J2 /opt/project/data               -> J2 depuis data/J2/ (livraison complète)
# Les capteurs ne sont pas chargés ici : ils sont rejoués en flux par tools/stream_replay.py (lot 5).
# Idempotent : relancer remplace les fichiers, sans doublon.
set -euo pipefail
cd "$(dirname "$0")/.."
L="${1:-J1}"
SRC="${2:-/opt/project/data/echantillon}"

for jeu in commandes produits clients logs_web; do
  echo "Chargement $jeu ($L)..."
  docker compose exec -T namenode bash -c "
    set -e
    [ -d '$SRC/$L/$jeu' ] || { echo 'Dossier introuvable dans le conteneur : $SRC/$L/$jeu' >&2; exit 1; }
    hdfs dfs -mkdir -p '/data/landing/$jeu/$L'
    hdfs dfs -put -f '$SRC/$L/$jeu/'* '/data/landing/$jeu/$L/'
  "
done
docker compose exec -T namenode hdfs dfs -ls -R /data/landing | grep -v '^d' | awk '{print $5, $8}' | head -30
echo "Livraison $L chargée."
