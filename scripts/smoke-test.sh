#!/usr/bin/env bash
# Test de bout en bout : un job Spark s'exécute sur YARN et lit transactions.csv dans HDFS.
set -uo pipefail
cd "$(dirname "$0")/.."

out="$(scripts/submit.sh /opt/project/src/check_yarn.py 2>&1)"
echo "$out" | grep -E "MASTER|APPLICATION ID|LIGNES" || true

ok=1
echo "$out" | grep -qE "MASTER +: yarn" || { echo "ECHEC : le job ne s'exécute pas sur YARN" >&2; ok=0; }
echo "$out" | grep -qE "LIGNES COMMANDES +: 101200" || { echo "ECHEC : nombre de lignes de commandes différent de 101200" >&2; ok=0; }

if [ "$ok" -eq 1 ]; then echo "OK : plateforme opérationnelle."; else exit 1; fi
