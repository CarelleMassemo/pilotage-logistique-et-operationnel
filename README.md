# Plateforme Big Data – Pilotage logistique et industriel (GlobalTech Industries)

Prototype de plateforme Hadoop (HDFS, YARN) et Spark dans Docker Compose.
Énoncé de référence : version 5. Kit étudiant : version 3 (échantillon de J1, `tools/stream_replay.py`).
Le dictionnaire des fichiers bruts et les règles métier fournis par l'enseignant sont dans `docs/README_kit.md`.

## Services

| Service | Rôle | Interface |
| --- | --- | --- |
| `namenode` | Annuaire de HDFS (fichiers, blocs, emplacements) | http://localhost:9870 |
| `datanode1`, `datanode2` | Stockage des blocs, réplication 2 | |
| `resourcemanager` | Attribue CPU et mémoire aux applications | http://localhost:8088 |
| `nodemanager` | Exécute les conteneurs YARN (4 Go et 4 cœurs annoncés) | http://localhost:8042 |
| `spark-client` | Conteneur depuis lequel on lance `spark-submit` et `stream_replay.py` | |
| `spark-history` | Affiche les applications Spark terminées | http://localhost:18080 |
| `hdfs-init` | Prépare les volumes au démarrage, puis s'arrête | |

## Choix des images Docker (exigé par l'énoncé, lot 1)

| Besoin | Choix | Raison |
| --- | --- | --- |
| Hadoop (HDFS, YARN) | `apache/hadoop:3.5.0` | Image officielle du projet Apache, à la version Hadoop du cours. Vérifié dans nos conteneurs : Java 17.0.18, Python 3.12.3 |
| Client Spark | Image construite sur `apache/hadoop:3.5.0` avec `pyspark==3.5.3` (`spark-client/Dockerfile`) | Spark 3.5 imposé par l'énoncé. Le driver partage Java et Python avec les workers YARN, car PySpark exige la même version mineure de Python des deux côtés. Un job a été validé sur YARN avec cette combinaison |
| Écartée | `bitnami/spark` (skeleton d'origine) | Les images `bitnami/*` ne sont plus publiées sur `docker.io/bitnami` depuis septembre 2025 (README de l'enseignant) |

Coût mesuré : premier téléchargement de l'image Hadoop environ 112 s ; ensuite les images sont en cache.

## Prérequis

- Linux avec Docker et Docker Compose v2 ou plus (testé : Docker 29.1.2, Compose v5.0.0, Ubuntu).
- Environ 10 Go de mémoire disponibles pour les conteneurs.
- Accès Internet au premier lancement (images Docker et PySpark).

## Démarrage rapide


git checkout -b feat/kit-v3
unzip -o /chemin/vers/skeleton_v3_plateforme.zip
cd skeleton
rm -f data/transactions.csv data/customers.csv data/products.csv data/events.jsonl
chmod +x scripts/*.sh tools/stream_replay.py
docker compose down -v
time scripts/start.sh
scripts/smoke-test.sh
docker compose exec spark-client python3 /opt/project/tools/stream_replay.py \
  --src /opt/project/data/echantillon/J1/capteurs --hdfs-dest /data/landing/capteurs --speed 20 --limit 10
docker compose exec namenode hdfs dfs -ls /data/landing/capteurs

```bash
scripts/start.sh        # démarre tout, crée l'arborescence HDFS et charge la livraison J1 (échantillon)
scripts/smoke-test.sh   # vérifie qu'un job Spark sur YARN lit les 101 200 lignes de commandes
```

## Commandes courantes

```bash
# Lancer un job Spark sur YARN
scripts/submit.sh /opt/project/src/check_yarn.py

# Charger une autre livraison (J2, J3) depuis un dossier monté dans data/
scripts/load-delivery.sh J2 /opt/project/data

# Rejouer le flux capteurs vers HDFS (un fichier toutes les 5 s ; --speed 10 pour accélérer)
docker compose exec spark-client python3 /opt/project/tools/stream_replay.py \
  --src /opt/project/data/echantillon/J1/capteurs --hdfs-dest /data/landing/capteurs --speed 10

# Commandes HDFS (toujours dans le conteneur namenode)
docker compose exec namenode hdfs dfs -ls -R /data
docker compose exec namenode hdfs dfsadmin -report

# Arrêter en gardant les données HDFS
docker compose down

# Tout effacer, données HDFS comprises, puis repartir de zéro
docker compose down -v && scripts/start.sh
```

Les trois volumes HDFS (`hdfs-nn`, `hdfs-dn1`, `hdfs-dn2`) s'effacent toujours ensemble : si le NameNode est réinitialisé
seul, les DataNodes refusent de s'y connecter.

## Arborescence HDFS

| Dossier | Contenu |
| --- | --- |
| `/data/landing/<jeu>/<livraison>/` | Fichiers reçus tels quels, pour `commandes`, `produits`, `clients`, `logs_web`, et la livraison `J1`, `J2` ou `J3` |
| `/data/landing/capteurs/` | Fichiers JSON Lines déposés par `stream_replay.py` (source du streaming, lot 5) |
| `/data/bronze/` | Données brutes en Parquet, partitionnées par date d'ingestion (lot 2) |
| `/data/silver/` | Données typées, nettoyées, historisées (lot 3) |
| `/data/gold/` | Modèle en étoile et indicateurs (lot 4) |
| `/data/rejects/` | Lignes écartées avec leur motif |
| `/data/checkpoints/` | État du streaming |
| `/spark-logs/` | Journaux d'événements Spark, lus par le History Server |

## Mémoire

namenode 1 Go, DataNodes 0,5 Go chacun, resourcemanager 0,75 Go, nodemanager 5,5 Go (dont 4 Go annoncés à YARN),
spark-client 1,25 Go, spark-history 0,5 Go : 10 Go au total.

## Pièges connus

- **`hadoop.env`** : `docker compose` le lit dans le dossier où se trouve `docker-compose.yml`. Un fichier au mauvais endroit donne
  `Total Nodes:0` et des jobs qui s'exécutent en local (`job_local...`).
- **Pas de `$VARIABLE` dans `hadoop.env`** : Compose la remplace par celle de la machine hôte. Écrire le chemin en dur.
- **Pas de `SPARK_CONF_DIR` dans l'environnement d'un conteneur** : le script de démarrage de l'image Hadoop plante dessus.
  `scripts/submit.sh` la fournit au lancement.
- **`/spark-logs` doit exister** avant le premier job Spark : `scripts/init-hdfs.sh` le crée.
- **Reconnaître un vrai job YARN** : identifiant `application_...` et présence sur http://localhost:8088.
- **Chaque part CSV de commandes a son en-tête** : Spark le saute fichier par fichier avec `header=true` (vérifié : 101 200 lignes), mais
  un `cat` des parts mélangerait les en-têtes aux données.

## Structure du dépôt

```
docker-compose.yml     services et volumes
hadoop.env             configuration Hadoop (variables transformées en XML)
conf/                  app.json et spark-defaults.conf
data/echantillon/J1/   échantillon fourni par l'enseignant (commandes, produits, clients, logs_web, capteurs)
docs/README_kit.md     dictionnaire des fichiers bruts et règles métier de l'enseignant
spark-client/          Dockerfile du client Spark
src/                   jobs Spark
tools/                 stream_replay.py (fourni par l'enseignant)
scripts/               start.sh, init-hdfs.sh, load-delivery.sh, submit.sh, smoke-test.sh
tests/                 tests (lot 8)
```
