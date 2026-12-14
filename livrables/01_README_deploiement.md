# GlobalTech Industries — déploiement

## Présentation et état réel

Prototype de lakehouse logistique et industriel sur Hadoop HDFS/YARN et PySpark 3.5.3. Le chemin de traitement batch implémenté est :

1. fichiers J1 atterris dans HDFS ;
2. `src/bronze.py` écrit les données brutes en Parquet ;
3. `src/silver.py` typifie, contrôle, dédoublonne et écrit les rejets ;
4. `src/gold.py` construit le modèle en étoile et six KPI.

Le dépôt contient les échantillons J1, les scripts d’exploitation et un outil de rejeu des fichiers capteurs. Il ne contient pas les données J2/J3, de consommateur Spark Structured Streaming, ni de job MapReduce. `src/main.py` est encore un point de départ avec un TODO et ne lance pas cette chaîne complète. Les commandes de ce guide utilisent donc les jobs réellement présents.

## Architecture Docker Compose

| Service | Rôle et limites déclarées | Port publié |
|---|---|---:|
| `namenode` | Métadonnées HDFS, volume persistant `hdfs-nn`, limite 1 Gio | 9870 |
| `datanode1`, `datanode2` | Blocs HDFS, volumes `hdfs-dn1` et `hdfs-dn2`, 512 Mio chacun | — |
| `resourcemanager` | Ordonnancement YARN, limite 768 Mio | 8088 |
| `nodemanager` | Un NodeManager, conteneurs YARN, limite Docker 5 632 Mio ; annonce à YARN 4 096 Mio et 4 vcores | 8042 |
| `spark-client` | Client de soumission Spark, limite 1 280 Mio | — |
| `spark-history` | History Server, limite 512 Mio, journaux dans `hdfs:///spark-logs` | 18080 |
| `hdfs-init` | Initialise les volumes et les droits, puis s’arrête | — |

Budget Docker déclaré : 1 + 2 × 0,5 + 0,75 + 5,5 + 1,25 + 0,5 = **10 Gio**. La capacité YARN annoncée (4 Gio) est inférieure à la limite Docker du NodeManager (5,5 Gio), afin de laisser une marge au processus et au système. Les contrôles stricts pmem/vmem du NodeManager sont désactivés dans `hadoop.env` : c’est un compromis de démonstration à surveiller, pas un réglage de production.

## Images

- HDFS et YARN utilisent `apache/hadoop:3.5.0`, image Apache correspondant à la version Hadoop choisie. Le README du dépôt indique Java 17.0.18 et Python 3.12.3 vérifiés dans les conteneurs.
- `spark-client` et `spark-history` sont construits depuis [`spark-client/Dockerfile`](../spark-client/Dockerfile), basé sur la même image Hadoop, avec `pyspark==3.5.3`. Cette base commune évite de diverger sur Java et Python entre driver et workers.
- Les images `bitnami/*` ne sont pas utilisées. La raison consignée dans le README du projet et le kit est leur indisponibilité sur `docker.io/bitnami` depuis septembre 2025.

Le dépôt rapporte environ 112 secondes pour un téléchargement initial Hadoop antérieur ; le premier build client installe également PySpark. Ces chiffres ne garantissent pas la durée d’un nouveau poste. Le démarrage en moins de 10 minutes est un objectif réaliste avec Docker prêt, un réseau fonctionnel et/ou des images en cache, non un SLA.

## Prérequis

- Docker Engine et Docker Compose v2+ ; le README indique un essai sous Linux/Ubuntu avec Docker 29.1.2 et Compose 5.0.0.
- Environ 10 Gio de mémoire disponibles pour les limites déclarées des conteneurs.
- Accès réseau au premier téléchargement/build.
- Les scripts `scripts/*.sh` sont des scripts Bash : sur Windows, les exécuter depuis WSL2/Linux, à la racine du dépôt.

## Démarrage, moins de 10 minutes visées

```bash
# Depuis la racine du dépôt. Au premier lancement, le build et le pull prennent plus longtemps.
chmod +x scripts/*.sh
scripts/start.sh
```

`scripts/start.sh` exécute `docker compose up -d --build`, attend la disponibilité HDFS via `scripts/init-hdfs.sh`, crée les répertoires de base et charge l’échantillon J1 via `scripts/load-delivery.sh J1`.

Le script d’attente HDFS accepte jusqu’à 3 minutes pour voir le safe mode désactivé et deux DataNodes. Un dépassement n’est pas transformé en succès : il affiche les journaux NameNode et retourne une erreur.

### Santé et interfaces Web

```bash
docker compose ps
docker compose exec namenode hdfs dfsadmin -safemode get
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -ls -R /data
curl -I http://localhost:9870
curl -I http://localhost:8088
curl -I http://localhost:18080
```

Les trois URL sont respectivement le NameNode, YARN ResourceManager et Spark History Server. Confirmer un vrai lancement YARN dans `http://localhost:8088` avec un identifiant `application_...` ; `job_local...` n’est pas une preuve d’exécution YARN.

### Test de fumée et tests unitaires

```bash
scripts/smoke-test.sh
```

Ce test soumet `src/check_yarn.py` et vérifie `MASTER : yarn` ainsi que 101 200 lignes de commandes dans l’échantillon J1.

Pour les tests Python sur l’hôte (Python compatible, Java 17 et environnement local configurés) :

```bash
python -m pip install -r requirements.txt
python -m pytest -q
```

Les dépendances déclarées sont PySpark 3.5.3 et pytest 8.3.3. Le dépôt ne contient pas de workflow dans `.github/workflows/` : ces tests sont disponibles localement, mais une exécution CI n’est pas documentée ni configurée ici.

## Arrêt et persistance

```bash
docker compose down
```

Cette commande arrête les conteneurs sans supprimer les volumes HDFS. `docker compose down -v` détruit toutes les données HDFS et ne doit être utilisé que pour une remise à zéro volontaire ; les trois volumes NameNode/DataNodes doivent être réinitialisés ensemble.

Pour reprendre après `down`, utiliser `docker compose up -d` puis vérifier les services. Pour recharger le J1 de démonstration, lancer `scripts/load-delivery.sh J1`. Le script `scripts/start.sh` est aussi prévu pour le démarrage complet et rejoue cette livraison.

## Structure et références

- Configuration conteneur/YARN : [`docker-compose.yml`](../docker-compose.yml), [`hadoop.env`](../hadoop.env), [`conf/spark-defaults.conf`](../conf/spark-defaults.conf).
- Paramètres applicatifs : [`conf/app.json`](../conf/app.json) ; le mode local de test est défini dans [`conf/app.local.json`](../conf/app.local.json).
- Arborescence et règles métier des sources : [`docs/README_kit.md`](../docs/README_kit.md).
- Les droits et quotas du lakehouse sont appliqués séparément par `scripts/setup-hdfs-lakehouse.sh` ; ils ne sont pas appelés par `scripts/start.sh`.
