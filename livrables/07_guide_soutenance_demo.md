# Conducteur de soutenance — démonstration 15 minutes

## Préparation avant le chronomètre

Sur un terminal à la racine du dépôt :

```bash
scripts/start.sh
scripts/smoke-test.sh
docker compose exec namenode hdfs dfs -ls -R /data
```

Ouvrir les pages `http://localhost:9870`, `http://localhost:8088` et `http://localhost:18080`. Préparer une application YARN terminée pour que le History Server affiche une exécution. Ne pas promettre un temps fixe : le démarrage dépend du cache d’images et des ressources du poste.

Le seul lot de données réellement présent est l’échantillon J1. J2/J3 sont mentionnés dans le kit et acceptés par les scripts, mais leurs livraisons ne sont pas fournies. Le replay capteurs est disponible ; aucun job Spark Structured Streaming ou MapReduce ne l’accompagne.

## Déroulé minuté et prises de parole en binôme

| Temps | Intervenant | Démonstration / commande | Message à faire passer |
|---|---|---|---|
| 00:00–01:00 | A | Présenter le besoin métier et l’architecture Mermaid de [02_dictionnaire_donnees_et_architecture.md](02_dictionnaire_donnees_et_architecture.md). | Lots de commandes, clients/produits versionnés, logs et fichiers capteurs. Distinguer livrables réellement présents et cible. |
| 01:00–03:00 | B | Montrer Compose : `docker compose ps`, puis les pages NameNode `:9870` et ResourceManager `:8088`. | Deux DataNodes, un NodeManager, Spark soumis à YARN, limites mémoire Docker totalisant 10 Gio. |
| 03:00–05:00 | A | Sur NameNode : `docker compose exec namenode hdfs dfs -ls -R /data`. Montrer Bronze/Silver/Gold/Rejects et expliquer le landing. | HDFS comme stockage durable ; le script `scripts/setup-hdfs-lakehouse.sh` applique les quotas si exécuté explicitement. |
| 05:00–07:00 | B | Lancer `scripts/smoke-test.sh`, puis montrer `application_...` dans YARN UI. | Le test confirme `MASTER: yarn` et 101 200 lignes J1 ; ce n’est pas un job exécuté en mode local. |
| 07:00–09:00 | A | Lancer/reporter `scripts/submit.sh --master yarn /opt/project/src/bronze.py --delivery J1 --ingestion-date 2026-01-31`, puis présenter Silver et sa table Rejects. | Schémas explicites, contrôles qualité, déduplication, champs clients hachés, SCD2 produits et équation de réconciliation. |
| 09:00–11:00 | B | Soumettre les jobs Silver/Gold si le temps le permet ; montrer Gold et `http://localhost:18080`. | `fact_commandes`, six tables KPI, audit Spark dans HDFS et History Server. |
| 11:00–12:30 | A | Rejouer 2 ou 3 fichiers capteurs : commande ci-dessous ; vérifier le landing. | Producteur capteurs et dépôt atomique sont disponibles ; préciser que le consommateur Spark Streaming, watermark et agrégat ne sont pas dans l’état actuel du dépôt. |
| 12:30–14:00 | B | Montrer le diagnostic `scripts/submit.sh --master yarn /opt/project/src/explore_j1.py --delivery J1` si l’application est déjà préparée ; commenter le ratio mesuré ou son emplacement réservé. | Ratio max/p50 sur `product_id` calculé par exploration ; aucune correction salting démontrée et aucun benchmark comparatif enregistré. |
| 14:00–15:00 | A puis B | Conclusion : architecture, limites et prochaines mesures. Réponse courte de chacun à une question croisée. | Ne pas transformer les éléments à compléter en résultats prétendument mesurés. |

Commande pour le segment capteurs (elle peut durer selon `--speed`; l’option `--limit` la borne) :

```bash
docker compose exec spark-client python3 /opt/project/tools/stream_replay.py \
  --src /opt/project/data/echantillon/J1/capteurs \
  --hdfs-dest /data/landing/capteurs --speed 20 --limit 3
docker compose exec namenode hdfs dfs -ls /data/landing/capteurs
```

### Soumissions Batch réelles

Si Bronze/Silver sont prêts et que la démonstration dispose du temps nécessaire :

```bash
scripts/submit.sh --master yarn /opt/project/src/bronze.py \
  --delivery J1 --ingestion-date 2026-01-31
scripts/submit.sh --master yarn /opt/project/src/silver.py --delivery J1
scripts/submit.sh --master yarn /opt/project/src/gold.py --delivery J1 --preview
```

Chaque job soumet une application distincte. Prévoir le temps d’exécution avant la soutenance ; la démonstration ne doit pas dépendre de l’obtention d’un résultat non mesuré pendant les 15 minutes.

## Interfaces et éléments visuels

- **NameNode `:9870`** : état du cluster et des DataNodes, HDFS.
- **YARN `:8088`** : application Spark, statut, durée et ressources.
- **History Server `:18080`** : DAG/stages des applications terminées si les journaux d’événements sont disponibles.
- **NodeManager `:8042`** : état du nœud d’exécution.
- **HDFS CLI** : répertoires et fichiers sous `/data`.

Aucune capture d’écran ni export de benchmark n’est présent dans le dépôt au moment de la rédaction. Pour constituer une preuve, capturer les interfaces au cours d’une exécution réelle et annoter la date, le jeu, l’ID YARN et la configuration. Les liens web seuls ne remplacent pas des captures livrées.

## Questions croisées — réponses factuelles

**Pourquoi distinguer Bronze, Silver et Gold ?**  
Bronze conserve les lectures brutes typées en chaînes et leur provenance ; Silver applique règles, déduplication et rejets ; Gold produit modèle en étoile et KPI. Les chemins HDFS sont configurables dans `conf/app.json`.

**Comment l’historique produit est-il appliqué à une commande ?**  
Silver crée `valid_from`, `valid_to` et `is_current`; Gold joint la commande à la version dont l’intervalle contient `order_ts`. Le test Gold couvre une commande avant et une commande à la date d’effet.

**Quelle est la règle de CA ?**  
`quantity × unit_price_eur`, sauf `CANCELLED` qui donne zéro et est filtré des KPI CA ; les commandes `RETURNED` ne sont pas exclues de ce calcul par le code courant.

**Que signifie l’équation de qualité ?**  
Pour chaque jeu Silver traité, chaque enregistrement d’entrée est classé exactement dans une catégorie propre, rejetée ou doublon ; le job lève une exception si `propres + rejets + doublons != total`.

**Le streaming capteurs est-il complet ?**  
Non. Le dépôt contient `tools/stream_replay.py` et le landing HDFS. Il ne contient pas de job Structured Streaming, watermark, fenêtre, checkpoint consommateur, sortie idempotente ou agrégat Gold capteurs.

**Comment est traité le skew ?**  
`explore_j1.py` calcule le ratio `max(order_count) / p50(order_count)` sur `product_id`. AQE est activé, mais aucune valeur de ratio, correction salting ou comparaison mesurée n’est stockée dans le dépôt.

**MapReduce est-il implémenté ?**  
Non. Le smoke test existant est Spark sur YARN. Aucun mapper/reducer ou commande Hadoop Streaming n’est fourni.

**Pourquoi réplication 2 ?**  
Le Compose n’a que deux DataNodes et `hadoop.env` fixe `dfs.replication=2`. Cela peut maintenir une copie lors de la panne d’un nœud si les placements sont distincts, mais réduit temporairement la redondance ; ce n’est pas une tolérance x3.

## Références et mesures à compléter

Les déploiements, commandes batch, règles, schémas et limites sont détaillés dans [01_README_deploiement.md](01_README_deploiement.md), [02_dictionnaire_donnees_et_architecture.md](02_dictionnaire_donnees_et_architecture.md), [03_rapport_technique.md](03_rapport_technique.md), [04_tableau_benchmark_finops.md](04_tableau_benchmark_finops.md), [05_fiche_incident_datanode.md](05_fiche_incident_datanode.md) et [06_runbook_exploitation.md](06_runbook_exploitation.md). Avant de présenter un résultat de performance ou d’incident, exécuter la commande correspondante dans ces documents et remplacer les marqueurs avec les sorties constatées.
