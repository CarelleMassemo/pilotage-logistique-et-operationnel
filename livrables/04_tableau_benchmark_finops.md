# Benchmark et FinOps — état des preuves

## Périmètre des résultats disponibles

Le dépôt ne fournit pas de journal de benchmark, de capture d’interface, de sortie `explain()` ni de comparaison chronométrée. `output/audit_runs/` contient des fichiers Parquet d’audit, pas une preuve lisible d’un benchmark de performance. Les chiffres ci-dessous distinguant les données attendues des tests et les mesures réelles ; aucun temps ne doit être déduit des seuls tests.

Le KPI de référence retenu pour les essais comparatifs est `kpi_ca_mensuel_pays` (CA mensuel par pays, hors commandes annulées). Les tables sont écrites en Parquet et la mesure doit porter sur le même lot J1, les mêmes ressources YARN et la même sortie logique.

## Comparaison naïf / optimisé et leviers

Le dépôt contient la chaîne fonctionnelle décrite dans `src/gold.py`, mais pas de branche « naïve » mesurée ni de variante optimisée dédiée. L’ordre ci-dessous est un **ordre de priorité expérimental**, pas un classement de gains constatés. Les temps et tailles restent à mesurer.

| Priorité à tester | Levier | État actuel | Variante à comparer | Impact attendu (hypothèse) | Coût / limite | Mesure |
|---:|---|---|---|---|---|---|
| 1 | Skew `product_id` | Exploration calcule `max / p50` ; aucune salting explicite. AQE activé globalement. | Référence actuelle vs salting correctement désalté ou AQE, mêmes jointures et KPI. | Potentiellement élevé si quelques produits dominent le shuffle ; dépend de la distribution. | Salting ajoute des lignes/clés et complexité ; AQE peut ne pas corriger le cas considéré. | Ratio plus durée du job dans la table ci-dessous. |
| 2 | Format / codec | Parquet est utilisé en sorties Bronze/Silver/Gold ; le dossier audit contient des fichiers Snappy. | Comparer au même jeu une lecture CSV brute contre lecture Parquet compressée, ou comparer les codecs via une variante de benchmark. | Gains surtout sur I/O et stockage, non présumés pour CPU/shuffle. | Compression consomme du CPU ; CSV n’est pas une sortie de pipeline alternative prévue. | Temps lecture + écriture et octets consommés. |
| 3 | Partitionnement | Bronze partitionné par `ingestion_date`; Silver/Gold non partitionnés dans les écritures actuelles. | KPI non partitionné vs partition Gold pertinente et filtre de requête équivalent. | Peut réduire le scan si le filtre élimine des partitions ; aucun bénéfice garanti sans prédicat sélectif. | Petites partitions/fichiers, métadonnées et coût de maintenance. | Temps et octets scannés pour le même mois/pays. |
| 4 | Cache | Silver persiste les lignes classifiées en `MEMORY_AND_DISK`; le fait Gold n’est pas mis en cache. | KPI 1 sans persistance du fait vs plusieurs lectures du fait persisté. | Peut aider quand le fait est réutilisé dans plusieurs agrégats. | Pression mémoire/éviction, occupation disque et coût d’écriture du cache. | Temps du premier et des traitements suivants, mémoire/spill. |

### Résultats à remplir

| Version | Lot / lignes Silver | Durée totale | Durée KPI `kpi_ca_mensuel_pays` | Lignes sortie KPI | Octets lus/écrits | Statut |
|---|---:|---:|---:|---:|---:|---|
| Référence du dépôt | J1 ; test Gold attend 98 400 commandes en fait | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | code exécutable ; temps non enregistré |
| Variante optimisée | à définir, même résultat métier | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | aucune variante versionnée |

Commande reproductible pour chronométrer la référence et conserver une trace d’audit (temps mur mesuré par le shell, pas seulement la durée Spark) :

```bash
time scripts/submit.sh --master yarn /opt/project/src/gold.py --delivery J1
```

Avant le test, exécuter la chaîne Bronze/Silver et vérifier que les datasets source sont présents. `src/gold.py` écrit `duration_sec` par table dans l’audit ; pour obtenir le temps d’un KPI, consulter son enregistrement `layer='gold' AND dataset='kpi_ca_mensuel_pays'`. Pour remplir une comparaison, instrumenter la variante puis relancer avec le même cluster, le même échantillon, le même cache froid/chaud et la même commande. Le programme actuel réécrit toutes les tables Gold en séquence : le temps total n’est pas le temps isolé d’un seul KPI.

## Data skew sur `product_id`

`src/explore_j1.py` groupe les commandes par `product_id`, calcule `percentile_approx(order_count, 0.5)` (p50) et `max(order_count)`, puis affiche `max / p50`. La commande produit cette distribution et un ratio sur les données présentes :

```bash
scripts/submit.sh --master yarn /opt/project/src/explore_j1.py --delivery J1
```

| Lot | Produits distincts | p50 commandes/produit | p95 | p99 | max | Ratio max/p50 | Durée |
|---|---:|---:|---:|---:|---:|---:|---:|
| J1 échantillon | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] |

Ne pas qualifier le ratio de « skew sévère » sans valeur collectée et seuil méthodologique choisi. Pour attribuer un gain à AQE/salting, conserver aussi le plan, nombre de tâches, durée du stage de shuffle et volume spill.

| Méthode | Présente dans le dépôt ? | Points forts | Coûts / limites |
|---|---|---|---|
| Salting d’une clé chaude puis désalting/agrégation | Non | Répartit la clé fréquente sur plusieurs clés de travail si le hot key est identifié. | Complexifie les jointures et agrégations, duplication temporaire et risque d’erreur métier ; nécessite un nombre de sels évalué. |
| AQE / skew join | AQE activé (`spark.sql.adaptive.enabled=true`) ; correction effective non prouvée | Peut adapter l’exécution à partir de statistiques runtime, sans modifier la clé métier. | Dépend du plan et des seuils AQE ; l’activation seule ne prouve pas qu’un skew join a été détecté ou corrigé. |

**Résultats de durée, spill et tailles pour les deux méthodes : [À COMPLÉTER AVEC MESURE RÉELLE].** Lancer l’exploration ci-dessus pour obtenir la distribution ; lancer séparément les variantes de jointure une fois ajoutées, par exemple `time scripts/submit.sh --master yarn /opt/project/src/<job_de_benchmark_versionne>.py --delivery J1`. `<job_de_benchmark_versionne>.py` n’existe pas encore : aucune mesure comparative exécutable n’est disponible dans ce dépôt.

## Hadoop MapReduce Streaming vs Spark

Aucun mapper/reducer, fichier de streaming Hadoop, job JAR ou script de soumission MapReduce n’a été trouvé dans `src/`, `scripts/` ou le Compose. La commande de soumission du projet actuellement disponible est Spark ; `src/check_yarn.py` est un smoke test Spark, pas un job MapReduce.

| Critère | Hadoop MapReduce Streaming | Spark batch réel |
|---|---|---|
| Entrée de référence | [À COMPLÉTER AVEC MESURE RÉELLE] — aucun job présent | J1 commandes : le test source vérifie 101 200 lignes chargées |
| Temps d’exécution comparable | [À COMPLÉTER AVEC MESURE RÉELLE] | [À COMPLÉTER AVEC MESURE RÉELLE] |
| Complexité/lisibilité du code | [À COMPLÉTER] — aucune implémentation à comparer | Jobs PySpark modulaires (`bronze.py`, `silver.py`, `gold.py`), complexité à comparer avec le même calcul |
| Identifiant applicatif | [À COMPLÉTER] | YARN `application_...` à relever dans ResourceManager |

Pour obtenir un résultat valide : écrire et versionner un job Hadoop Streaming réalisant exactement le même indicateur et le même filtrage, puis lancer les deux jobs sur le même input HDFS et le même cluster. Pour la moitié Spark, la soumission réelle est :

```bash
time scripts/submit.sh --master yarn /opt/project/src/gold.py --delivery J1
```

**MapReduce : [À COMPLÉTER AVEC MESURE RÉELLE].** Il n’existe pas de commande d’exécution MapReduce valide à donner tant que le mapper/reducer et son format d’entrée/sortie ne sont pas ajoutés ; ne pas assimiler `check_yarn.py` à MapReduce.

## Coût de stockage HDFS : réplication x3 et RS-6-3

Comparaison arithmétique théorique, indépendante d’un benchmark : pour 1 TiB logique, réplication x3 stocke 3 TiB physiques ; Reed–Solomon 6+3 stocke 9 blocs pour 6 blocs de données, soit 1,5 TiB physiques. L’EC économise donc 50 % par rapport à x3 (1,5 contre 3), au prix de calculs de parité/CPU et d’une reconstruction plus coûteuse. RS-6-3 tolère la perte de jusqu’à trois unités de stockage/blocs dans le groupe de placement, sous réserve de placement sain.

| Stratégie | Données logiques | Stockage physique estimé | Surcoût vs logique | Tolérance annoncée |
|---|---:|---:|---:|---|
| Réplication x3 | 1 TiB | 3 TiB | +200 % | Jusqu’à 2 copies perdues si répliques distinctes |
| Erasure Coding RS-6-3 | 1 TiB | 1,5 TiB | +50 % | Jusqu’à 3 blocs perdus parmi 9 |
| Différence EC vs réplication x3 | 1 TiB | 1,5 TiB économisé | 50 % de stockage physique économisé vs x3 | CPU et coût de reconstruction supplémentaires |

Ce calcul n’est pas une mesure de la plateforme : le cluster actuel a deux DataNodes et `dfs.replication=2`. RS-6-3 est une comparaison théorique non déployable à cette échelle, et la réplication x3 n’est pas le réglage de ce dépôt. À l’échelle réelle, pour un volume logique `V`, les estimations sont `3V` contre `1,5V`.

## Autres mesures absentes

- **Durée YARN du smoke test : [À COMPLÉTER AVEC MESURE RÉELLE].** Exécuter `time scripts/submit.sh --master yarn /opt/project/src/check_yarn.py` et noter `duration_sec`/l’identifiant `application_...`.
- **Durée de démarrage : [À COMPLÉTER AVEC MESURE RÉELLE].** Exécuter `time scripts/start.sh` sur un poste documenté ; préciser si les images sont en cache.
- **Sortie de santé HDFS : [À COMPLÉTER AVEC MESURE RÉELLE].** Exécuter `docker compose exec namenode hdfs dfsadmin -report` et `docker compose exec namenode hdfs fsck /data -files -blocks -locations`.
- **Plans d’exécution : [À COMPLÉTER AVEC MESURE RÉELLE].** Suivre les commandes d’`explain('formatted')` du rapport technique ; aucun plan n’est enregistré actuellement.
