# Rapport technique

## Portée et règles métier

Le code déployable est un prototype batch sur HDFS/YARN : Bronze, Silver, Gold et audit sont implémentés dans `src/`. L’échantillon versionné est J1. Les lots J2/J3 sont acceptés par la configuration et les scripts de chargement, mais les jeux réels ne figurent pas dans le dépôt.

Règles établies par `docs/README_kit.md` et appliquées dans le code :

- Fuseau Spark `Europe/Paris` (`conf/app.json`, `build_spark_session`). Les timestamps commandes sans offset sont interprétés dans ce fuseau ; les logs Apache embarquent un offset.
- Le montant d’une commande est `quantity × unit_price_eur`, arrondi à deux décimales. `CANCELLED` donne un montant nul et est exclu des KPI de CA. `RETURNED` n’est pas exclu du CA par cette règle ; le KPI 6 mesure séparément retours et annulations.
- `produits.unit_price_eur` est le prix catalogue versionné. Gold associe la version valide au `order_ts`, intervalle `valid_from <= order_ts < valid_to` (borne supérieure exclue), ou `valid_to IS NULL`.
- Le kit fixe les alertes capteurs à température > 85 °C, vibration > 12 mm/s et pression > 8 bar. Ces seuils sont documentés dans le kit, mais aucun job consommateur capteur ni détection d’alerte capteur n’est implémenté.
- Le KPI erreurs Web définit une alerte si le taux 5xx journalier atteint 2 %, le taux 404 atteint 5 %, ou si le taux 5xx dépasse la moyenne globale de plus de deux écarts-types.

## HDFS, droits et quotas

### Arborescence effectivement créée

`scripts/init-hdfs.sh` attend deux DataNodes actifs, puis crée `/data/landing`, `/data/bronze`, `/data/silver`, `/data/gold`, `/data/rejects`, `/data/checkpoints` et `/spark-logs`.

`scripts/setup-hdfs-lakehouse.sh` crée aussi `/data/gold/audit_runs`, attribue `hadoop` comme propriétaire sur Bronze/Silver/Gold/Rejects et applique :

| Chemin | Mode | Quota fichiers/répertoires | Quota d’espace |
|---|---:|---:|---:|
| `/data/bronze` | 750 | 5 000 | 4 Gio |
| `/data/silver` | 750 | 5 000 | 4 Gio |
| `/data/rejects` | 750 | 2 000 | 1 Gio |
| `/data/gold` | 755 | 3 000 | 2 Gio |
| `/data/gold/audit_runs` | 755 | hérite du quota Gold | hérite du quota Gold |

Les quotas d’espace HDFS comptent le stockage physique répliqué. Le landing, les checkpoints et les journaux Spark ne reçoivent pas de quota ou de droits spécifiques par ce script. Important : `scripts/start.sh` appelle `init-hdfs.sh` et `load-delivery.sh`, pas `setup-hdfs-lakehouse.sh`. Exécuter explicitement le script de configuration lakehouse si ces ACL/quotas doivent être présents.

### Réplication et limites

`hadoop.env` définit `dfs.replication=2`, soit deux copies sur les deux DataNodes. Cette configuration de démonstration protège contre la perte d’un DataNode si les deux répliques sont bien placées sur des nœuds distincts ; elle ne permet pas de maintenir deux copies après une perte et n’est pas une tolérance à deux pannes. Aucun contrôle de quota ne porte sur `/data/landing`.

## Choix de stockage et évolution de schéma

- Tous les jobs Bronze/Silver/Gold écrivent en Parquet. L’échantillon d’audit présent dans `output/audit_runs/` porte l’extension `.snappy.parquet` ; les écritures Spark utilisent le codec Parquet Snappy par défaut de la configuration courante.
- Bronze partitionne uniquement par `ingestion_date`, avec `spark.sql.sources.partitionOverwriteMode=dynamic` : une relance remplace les partitions d’ingestion ciblées sans effacer les autres dates.
- Silver et Gold écrivent les datasets complets avec `mode("overwrite")`, sans partitionnement de sortie déclaré.
- Silver lit les partitions Bronze avec `mergeSchema=true`, complète les champs manquants par NULL et met en JSON les champs source supplémentaires sous `extra_attributes`. Ceci absorbe une évolution simple, mais n’est pas un registre de schéma ni une garantie de compatibilité sémantique.
- Les conversions et contrôles reposent sur des `StructType` explicites dans `src/schemas.py`, et non sur `inferSchema`.

## Qualité et pseudonymisation

Les contrôles de validité alimentent des codes de motif (par exemple `invalid_order_ts`, `invalid_quantity`, `invalid_unit_price`, `invalid_country`, `invalid_status`). Le même DataFrame classifie les lignes en propres, rejetées ou doublons ; les motifs sont concaténés dans `motif_rejet`. Les doublons sont définis par dataset : commandes par `order_id`, produits par `(product_id, updated_at)`, clients par `customer_id`, logs par ligne brute. Les fenêtres de classement choisissent une version selon les colonnes de fraîcheur décrites dans `src/silver.py`.

Réconciliation imposée dans `_classify_single_pass` :

```text
propres + rejets + doublons = total
```

Les compteurs sont calculés depuis le DataFrame classifié persisté, comparés au nombre total et une divergence lève une exception. `test_silver.py` vérifie l’égalité sur des cas contrôlés et l’échantillon J1.

Les noms, email, téléphone et identifiants personnels retenus en Silver utilisent des expressions Spark natives (`sha2`, `concat_ws`, normalisation `lower`/`trim`), sans UDF Python classique. L’empreinte est déterministe avec le même sel ; un hachage sans sel secret rotatif ne constitue pas un anonymat irréversible. L’identifiant client source et le nom de société restent en Silver/Gold : limiter l’accès demeure nécessaire.

## Modèle Gold et KPI

Le code écrit `dim_clients`, `dim_produits` SCD2, `dim_temps`, `fact_commandes` et six KPI documentés dans [le dictionnaire](02_dictionnaire_donnees_et_architecture.md). La clé produit est historisée en Silver via une fenêtre `lead(valid_from)` ; la jointure temporelle de Gold relie la bonne version à chaque commande. Les KPI appliquent l’exclusion des `CANCELLED` là où ils calculent le CA, sauf la ventilation du KPI 6 qui doit afficher les annulations.

Le code de [`src/gold.py`](../src/gold.py) ne contient pas d’agrégat de capteurs. Ne pas lui attribuer les seuils capteurs du sujet.

## Streaming : état réel et écarts

[`tools/stream_replay.py`](../tools/stream_replay.py) trie les fichiers `.jsonl`, attend 5 secondes par fichier par défaut, et permet `--speed`, `--start-at` et `--limit`. En local, il écrit dans un fichier temporaire caché puis le renomme. En mode HDFS, il exécute `hdfs dfs -put -f`.

En revanche, le dépôt ne contient aucun `readStream`, `writeStream`, `withWatermark`, `dropDuplicates` de streaming, `StreamingQuery`, logique de fenêtre streaming, écriture idempotente d’agrégats ni consommation d’un checkpoint. Le répertoire `/data/checkpoints` est seulement créé. Il n’est donc pas exact de promettre une reprise Structured Streaming ou une sortie Gold sans doublons. Ces éléments restent à implémenter avant de renseigner la configuration de fenêtre, watermark, clé de déduplication et checkpoint réel.

## Qualité logicielle et exploitation

- Modules séparés : configuration (`config.py`), schémas (`schemas.py`), transformations de couches, audit et utilitaires Spark.
- Paramètres externes en JSON et variables d’environnement (`APP_CONF`, `APP_DELIVERY`, `SPARK_MASTER`, `SPARK_SHUFFLE_PARTITIONS`, `GLOBALTECH_PSEUDONYM_SALT`).
- Audit Parquet append-only des durées, statuts et compteurs ; chaque écriture génère un nouveau `run_id`.
- Tests pytest locaux pour config, audit, exploration, Bronze, Silver, Gold. Les tests emploient Spark `local[2]`; `requirements.txt` liste PySpark 3.5.3/pytest 8.3.3.
- Aucune définition de workflow `.github/workflows/` n’est présente.
- `scripts/smoke-test.sh` valide un job de lecture sur YARN. `scripts/submit.sh` passe `SPARK_CONF_DIR=/opt/project/conf` au moment de la soumission. Il ne faut pas injecter `SPARK_CONF_DIR` dans l’environnement commun du Compose : le commentaire du Compose indique que l’entrypoint Hadoop échoue dans ce cas.

## Plans Spark `explain()` : reproductibilité et limites

Aucun appel `explain()` ni sortie de plan n’est conservé dans le dépôt. La commande suivante affiche trois plans sur des données HDFS déjà produites. Le premier est volontairement naïf (égalité produit seule) ; le deuxième est la jointure temporelle actuelle ; le troisième est le KPI de moyenne mobile. Elle n’invente pas de plan « skew corrigé » : aucune salting ou autre correction explicite n’existe dans le code.

```bash
docker compose exec -T \
  -e SPARK_CONF_DIR=/opt/project/conf \
  -e PYTHONPATH=/opt/project/src \
  spark-client python3 -c "from config import load_config; from spark_utils import build_spark_session; from silver import silver_dataset_path; from gold import gold_table_path, build_fact_commandes, compute_kpi_ca_moyenne_mobile; c=load_config(); s=build_spark_session(c, 'plans-explain'); cmd=s.read.parquet(silver_dataset_path(c, 'commandes')); prod_s=s.read.parquet(silver_dataset_path(c, 'produits')); print('PLAN 1 - jointure naive sur product_id, sans validite temporelle'); cmd.join(prod_s, 'product_id', 'left').explain('formatted'); cli=s.read.parquet(gold_table_path(c, 'dim_clients')); prod=s.read.parquet(gold_table_path(c, 'dim_produits')); dt=s.read.parquet(gold_table_path(c, 'dim_temps')); fact=build_fact_commandes(cmd, cli, prod, dt); print('PLAN 2 - jointure facture actuelle avec intervalle SCD2'); fact.explain('formatted'); print('PLAN 3 - fenetres du KPI CA moyenne mobile'); compute_kpi_ca_moyenne_mobile(fact, dt).explain('formatted'); s.stop()"
```

Interprétation attendue à vérifier dans la sortie réelle, et non à substituer au plan :

1. **Jointure naïve** : la jointure par `product_id` seul peut faire correspondre plusieurs versions historiques et multiplier des commandes ; une jointure distribuée peut nécessiter un shuffle. Elle est fonctionnellement incorrecte pour le prix historique.
2. **Jointure SCD2 actuelle** : les prédicats temporels préservent la version applicable. Le plan réel révélera les scans Parquet, filtres, échanges et stratégie de jointure choisie par Spark/AQE. Ce n’est pas une correction de skew démontrée.
3. **Fenêtres KPI** : `rowsBetween(-6, 0)` pour la moyenne glissante de 7 lignes/jours et une fenêtre cumulative ordonnée par date peuvent ajouter un échange et un tri par clé de partition de fenêtre. La sortie réelle doit confirmer les opérateurs et partitions.

> **[À COMPLÉTER AVEC MESURE RÉELLE]** Coller les trois sorties `explain('formatted')` obtenues par la commande ci-dessus, avec la version Spark, les paramètres AQE et les volumes d’entrée.
>
> **[À COMPLÉTER AVEC MESURE RÉELLE]** Pour une véritable jointure corrigée du skew, implémenter et tester une variante (par exemple salting ou AQE mesuré), puis exécuter `explain('formatted')` sur cette variante. Il n’existe pas de commande de soumission de cette variante dans le dépôt actuel.

### Partitions et cache

La configuration cluster fixe `spark.sql.shuffle.partitions=8`; `conf/app.local.json` et les tests utilisent respectivement 4 et 2. Il n’existe pas de benchmark qui justifie ces valeurs. À mesurer sur le volume et le nombre de cœurs réellement alloués avant de les changer. AQE (`spark.sql.adaptive.enabled=true`) est activé dans `src/spark_utils.py`.

Le seul cache explicite repéré est `classified.persist(StorageLevel.MEMORY_AND_DISK)` dans Silver, réutilisé pour compter les classifications, écrire les rejets et nettoyer. Il est libéré en `finally`. Les jobs Gold ne font pas `cache()`/`persist()` de la table de faits. Ajouter un cache Gold n’est donc pas un comportement existant ; mesurer le gain contre le coût mémoire et l’éviction avant de le recommander.
