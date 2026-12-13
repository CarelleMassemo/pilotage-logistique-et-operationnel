# Plateforme Big Data — GlobalTech Industries

Prototype de plateforme de pilotage logistique et industriel construit avec Hadoop (HDFS, YARN) et Apache Spark. Le projet suit les livraisons J1, J2 et J3 et une architecture de données en couches Bronze, Silver et Gold.

La consigne complète se trouve dans [`docs/Projet_BigData_Hadoop_Spark_Tableaux.docx`](docs/Projet_BigData_Hadoop_Spark_Tableaux.docx). Le dictionnaire des données et les règles métier sont dans [`docs/README_kit.md`](docs/README_kit.md). La mémoire d’avancement est tenue dans [`docs/ETAT_PROJET.md`](docs/ETAT_PROJET.md).

## État d’avancement

- **Lot 1 — Plateforme : validé sur l’échantillon J1.** Démarrage rapporté en 36 s avec les images déjà présentes localement ; test YARN réussi avec 101 200 commandes.
- **Lot 2 — Bronze : ingestion J1 exécutée.** Quatre jeux sont écrits en Parquet. Deux exécutions le même jour ont donné les mêmes totaux.
- Les lots Silver, Gold, streaming complet, comparaison MapReduce/Spark, benchmarks et industrialisation restent à réaliser.

Les résultats ci-dessus sont ceux des essais rapportés sur l’environnement de développement ; ils ne constituent pas encore une validation de toutes les livraisons J2 et J3.

## Architecture

| Service | Rôle | Interface locale |
| --- | --- | --- |
| `namenode` | Métadonnées HDFS | http://localhost:9870 |
| `datanode1`, `datanode2` | Stockage HDFS, réplication configurée à 2 | — |
| `resourcemanager` | Ordonnancement YARN | http://localhost:8088 |
| `nodemanager` | Exécution des conteneurs YARN ; 4 Go et 4 vCores annoncés | http://localhost:8042 |
| `spark-client` | Exécution de `spark-submit` et du rejeu capteurs | — |
| `spark-history` | Historique des applications Spark | http://localhost:18080 |
| `hdfs-init` | Initialisation des volumes HDFS au démarrage | — |

Le cluster déclare deux DataNodes et un service NodeManager. La consigne mentionnant des « NodeManagers » au pluriel, la nécessité d’en ajouter un deuxième reste à confirmer.

### Versions et choix techniques

- Hadoop : `apache/hadoop:3.5.0`.
- Spark / PySpark : `3.5.3`, installé dans l’image du client Spark basée sur l’image Hadoop.
- Python vérifié dans les conteneurs : `3.12.3` ; Java : `17.0.18`.
- Le client Spark partage la base Hadoop des nœuds afin d’aligner Java et Python lors de l’exécution sur YARN.
- Environnement de test rapporté : Docker 29.1.2 et Docker Compose 5.0.0 sous Ubuntu.

## Prérequis

- Linux, Docker et Docker Compose v2 ou ultérieur.
- Environ 10 Go de mémoire disponibles pour les conteneurs.
- Accès Internet au premier lancement pour récupérer les images et dépendances.

## Démarrage et vérification

Depuis la racine du dépôt `skeleton` :

```bash
chmod +x scripts/*.sh tools/stream_replay.py
scripts/start.sh
scripts/smoke-test.sh
```

`start.sh` construit/démarre les services, attend HDFS, crée l’arborescence et charge les jeux batch J1 dans `/data/landing`. Le smoke test vérifie l’exécution sur YARN et le nombre attendu de commandes de l’échantillon : 101 200.

Pour repartir de zéro, y compris en supprimant les volumes HDFS :

```bash
docker compose down -v
scripts/start.sh
```

> `docker compose down -v` supprime les données HDFS persistées dans les volumes du projet. À n’utiliser que si cette suppression est voulue.

## Ingestion Bronze

L’ingestion Bronze lit les jeux batch déposés en landing, conserve les champs CSV en texte avec schéma explicite, ajoute les métadonnées de traçabilité et écrit du Parquet dans HDFS.

```bash
scripts/ingest-bronze.sh J1
```

La date d’ingestion est la date du jour par défaut. Elle peut être fournie explicitement pour rendre les rejeux reproductibles :

```bash
scripts/ingest-bronze.sh J1 2026-12-13
```

Le traitement couvre `commandes`, `produits`, `clients` et `logs_web`. Les CSV mal formés sont conservés dans Bronze avec leur contenu brut dans `_corrupt_record` ; les 56 lignes mal formées observées dans les commandes J1 sont comptées. L’écriture dynamique remplace la partition de la même livraison et de la même date d’ingestion, sans ajouter de doublons lors d’un rejeu avec ces mêmes paramètres. Le traitement détaillé des rejets et la qualité métier relèvent du lot Silver.

Résultats rapportés pour J1 :

| Jeu | Lignes source | Lignes écrites | Mal formées | Total Bronze |
| --- | ---: | ---: | ---: | ---: |
| Commandes | 101 200 | 101 200 | 56 | 101 200 |
| Produits | 592 | 592 | 0 | 592 |
| Clients | 5 127 | 5 127 | 0 | 5 127 |
| Logs web | 50 000 | 50 000 | 0 | 50 000 |

Le script affiche `CONTROLE : OK` lorsque le nombre de lignes écrites correspond au nombre de lignes lues.

## Chargement d’une livraison

Les données d’une livraison sont attendues dans un dossier visible depuis les conteneurs, avec l’organisation suivante :

```text
data/<livraison>/commandes/
data/<livraison>/produits/
data/<livraison>/clients/
data/<livraison>/logs_web/
```

Exemple de chargement d’une livraison J2 déjà placée dans `data/J2/` :

```bash
scripts/load-delivery.sh J2 /opt/project/data
scripts/ingest-bronze.sh J2
```

L’échantillon disponible dans le dépôt est sous `data/echantillon/J1/`. Les données réelles J2/J3 ne sont pas incluses dans cet échantillon ; il faut les fournir avant de lancer ces commandes.

## Rejeu des fichiers capteurs

Le script `tools/stream_replay.py` dépose les événements JSONL dans HDFS. Exemple limité à 10 fichiers, accéléré 20 fois :

```bash
docker compose exec spark-client python3 /opt/project/tools/stream_replay.py \
  --src /opt/project/data/echantillon/J1/capteurs \
  --hdfs-dest /data/landing/capteurs \
  --speed 20 --limit 10

docker compose exec namenode hdfs dfs -ls /data/landing/capteurs
```

Le dépôt des fichiers est conçu pour éviter que le consommateur lise un fichier partiellement écrit. Le pipeline Structured Streaming — fenêtres, watermark, déduplication, checkpoints, alertes et écriture idempotente — reste à développer.

## Arborescence HDFS

| Chemin | Usage |
| --- | --- |
| `/data/landing/<jeu>/<livraison>/` | Fichiers batch bruts reçus |
| `/data/landing/capteurs/` | Fichiers JSONL déposés par le rejeu capteurs |
| `/data/bronze/<jeu>/ingestion_date=AAAA-MM-JJ/livraison=Jx/` | Copie Parquet traçable des données brutes |
| `/data/silver/` | Données typées, contrôlées et historisées — à réaliser |
| `/data/gold/` | Modèle analytique et indicateurs — à réaliser |
| `/data/rejects/` | Lignes rejetées avec leur motif — à réaliser |
| `/data/checkpoints/` | État des traitements streaming — à réaliser |
| `/spark-logs/` | Journaux d’événements Spark pour le History Server |

Les droits et quotas HDFS sont configurés par `scripts/set-hdfs-policies.sh`, appelé par `scripts/start.sh`. Le quota d’espace est comptabilisé par HDFS en tenant compte de la réplication. Les trois volumes `hdfs-nn`, `hdfs-dn1` et `hdfs-dn2` doivent être conservés ou supprimés ensemble.

## Commandes d’exploitation

```bash
# État HDFS
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -ls -R /data

# Lancer directement un job Spark sur YARN
scripts/submit.sh /opt/project/src/check_yarn.py

# Arrêter les conteneurs en conservant les volumes HDFS
docker compose down
```

Pour les diagnostics de quota, consulter les quotas et l’espace consommé avec `hdfs dfs -count -q -h <chemin>`. Les tests réalisés dans `/tmp` ne remplacent pas les chemins applicatifs configurés sous `/data`.

## Structure du dépôt

```text
docker-compose.yml       Services Hadoop, YARN et Spark
hadoop.env               Configuration Hadoop injectée dans les conteneurs
conf/                    Configuration applicative et Spark
data/echantillon/J1/     Échantillon de données fourni
spark-client/            Image Docker du client Spark
src/                     Jobs PySpark, dont l’ingestion Bronze
scripts/                 Démarrage, chargement, politiques HDFS et soumission
tools/                   Outil de rejeu des fichiers capteurs
tests/                   Tests pytest (à compléter)
docs/                    Consigne, dictionnaire et mémoire du projet
```
