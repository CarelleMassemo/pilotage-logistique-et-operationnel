# Mémoire du projet — Plateforme Big Data

Dernière mise à jour : 13 décembre 2026  
Dépôt : `skeleton`  
Branche observée dans l’espace de travail : `feat/kit-v5-lot2`

## Objectif

Réaliser le projet pédagogique GlobalTech Industries avec Hadoop (HDFS, YARN) et Spark, selon la consigne `docs/Projet_BigData_Hadoop_Spark_Tableaux.docx`. Les livraisons attendues sont J1, J2 et J3. Les couches cibles sont Bronze, Silver et Gold, avec un traitement batch et un flux capteurs.

## Règle de collaboration

Avant toute modification du projet :
1. présenter les fichiers concernés et le contenu ou le diff proposé ;
2. attendre l’accord explicite de Ronaldo ;
3. appliquer uniquement les changements approuvés et en rendre compte.

Ce document consigne l’avancement et les preuves rapportées ou observées. Il doit être actualisé après les prochaines étapes validées.

## État par lot

| Lot | État | Avancement et preuves connues |
|---|---|---|
| 0 — Cadrage | À faire / non documenté dans le dépôt | Architecture cible, modèle UML ou en étoile, backlog, rôles et planning à formaliser. |
| 1 — Plateforme | Fonctionnelle, validée par essais rapportés | `scripts/start.sh` a démarré la plateforme en 36,081 s, images déjà disponibles localement. `scripts/smoke-test.sh` a confirmé Spark sur YARN et 101 200 commandes lues. Dix fichiers capteurs ont été déposés dans HDFS avec réplication 2. Compose déclare deux DataNodes mais un seul service NodeManager ; vérifier si le pluriel de la consigne impose plusieurs NodeManagers. |
| 2 — Bronze | J1 exécutée ; livraisons J2/J3 à faire | `src/bronze_ingest.py` écrit commandes, produits, clients et logs web en Parquet partitionné par date d’ingestion et livraison. Résultats rapportés pour J1 : commandes 101 200 (56 mal formées), produits 592, clients 5 127, logs web 50 000. Deux exécutions le même jour ont produit les mêmes nombres, compatible avec un rejeu sans doublon. Le script de politiques HDFS a appliqué droits et quotas. Vérifier les tests, le rejeu, J2/J3 et les droits/quota. |
| 3 — Silver | À faire | Typage, contrôles qualité, rejets avec motif, déduplication, SCD type 2 des produits, pseudonymisation et contrôle `propres + rejets + doublons = total`. Les 56 lignes mal formées sont comptées et conservées dans Bronze ; leur traitement dans Silver reste à implémenter. |
| 4 — Gold | À faire | Modèle en étoile et au moins six indicateurs, incluant top N par pays, moyenne mobile et prix produit applicable à la date de commande. |
| 5 — Streaming | Rejeu source disponible ; pipeline à faire | `tools/stream_replay.py` sait déposer les fichiers capteurs dans HDFS. Il reste fenêtres, watermark, déduplication, checkpoint/reprise, alertes et écriture idempotente. |
| 6 — MapReduce contre Spark | À faire | Réaliser le même calcul de chiffre d’affaires par pays avec comptage des lignes invalides, puis comparer mesures et complexité. |
| 7 — Performance | À faire | Benchmarks naïf/optimisé, analyse et correction du skew par deux méthodes, justification des choix, comparaison réplication 3 / erasure coding. |
| 8 — Industrialisation | Partiellement amorcée | Code en modules, dépendances déclarées et `.gitignore` présents. `tests/test_placeholder.py` est encore un placeholder. CI, vrais tests pytest, journalisation, table d’audit, panne DataNode et fiche d’incident restent à produire. |
| 9 — Rendu | Partiel | `README.md`, dictionnaire de données et consigne DOCX présents. Rapport technique, schéma d’architecture, runbook, benchmark, fiche d’incident et préparation de la soutenance restent à compléter. |

## Incidents et points à reprendre

- Le test HDFS `/tmp/qtest` a échoué après la création volontaire d’un quota de `1m` sur ce dossier. HDFS a rapporté 256 Mio d’espace consommé. Ce dossier de test ne fait pas partie des chemins configurés par `scripts/set-hdfs-policies.sh`.
- Test de quota `/tmp/qtest` résolu : quota supprimé avec `hdfs dfsadmin -clrSpaceQuota`, puis copie de `clients_J1.csv` réussie avec `hdfs dfs -put`.
- Avant un commit, vérifier `git status` et l’index. Une inspection précédente a montré des fichiers du lot 2 avec du contenu dans l’arbre de travail, mais des versions indexées vides ; ne pas supposer que le commit contient le contenu courant.
- Les validations du lot 2 rapportées dans le terminal ne prouvent pas encore l’ingestion de J2/J3 ni l’existence de tests automatisés.

## Prochaine reprise suggérée

1. Vérifier l’état Git actuel sans rien modifier.
2. Confirmer et sécuriser les fichiers du lot 2 avant commit, après présentation des opérations proposées.
3. Définir les critères de validation du lot 2 (J1/J2/J3, rejeu, comptes et quotas), puis discuter de l’intégration des rejets.
