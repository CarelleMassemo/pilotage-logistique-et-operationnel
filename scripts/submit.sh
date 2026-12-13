#!/usr/bin/env bash
# Lance un job Spark sur YARN depuis le conteneur spark-client.
# Usage : scripts/submit.sh /opt/project/src/check_yarn.py [options spark-submit]
# SPARK_CONF_DIR est fourni ici, au lancement, et non dans docker-compose.yml (voir le commentaire du compose).
set -euo pipefail
exec docker compose exec -e SPARK_CONF_DIR=/opt/project/conf spark-client spark-submit "$@"
