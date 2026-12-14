# Fiche d’incident — arrêt simulé d’un DataNode

> Scénario de procédure, non compte rendu d’une panne réellement observée. Le dépôt ne contient ni sortie `dfsadmin -report`/`fsck` d’un arrêt simulé, ni capture de validation. Remplacer les champs marqués par les sorties datées du cluster.

## 1. Symptôme

Simulation : arrêt temporaire de `datanode1` alors que les deux DataNodes sont initialement disponibles. Un DataNode devient injoignable ; HDFS peut afficher un seul DataNode vivant et des blocs sous-répliqués, puisque `dfs.replication=2` et que le cluster ne possède que deux DataNodes.

**Observation réelle : [À COMPLÉTER AVEC MESURE RÉELLE]** — noter heure, conteneur arrêté, statut NameNode, application éventuellement affectée et messages observés. Ne pas déclarer de perte de données sans preuve `fsck`.

## 2. Hypothèses

1. Arrêt contrôlé ou panne du conteneur DataNode ; conteneur arrêté ou non joignable depuis le NameNode.
2. Problème de volume ou de permissions, notamment si un volume DataNode a été réinitialisé séparément.
3. Le NameNode peut toujours servir des blocs dont une copie reste disponible ; avec facteur 2 et seulement deux DataNodes, la redondance est temporairement dégradée.
4. Si le NameNode et un DataNode sont perdus simultanément, les métadonnées/blocs disponibles peuvent être insuffisants. Ne pas supprimer un volume pour « réparer » l’incident.

## 3. Preuves

Capturer les deux commandes avant intervention et conserver la sortie :

```bash
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /data -files -blocks -locations
```

Examiner dans `dfsadmin -report` le nombre de DataNodes live/dead, les capacités et l’état du nœud. Dans `fsck`, relever l’état global, les fichiers/blocs, emplacements et blocs sous-répliqués ou manquants. Comparer les emplacements aux nœuds encore actifs.

```text
dfsadmin -report avant correction : [À COMPLÉTER AVEC MESURE RÉELLE]
Commande exacte : docker compose exec namenode hdfs dfsadmin -report

fsck /data avant correction : [À COMPLÉTER AVEC MESURE RÉELLE]
Commande exacte : docker compose exec namenode hdfs fsck /data -files -blocks -locations
```

Ne pas conclure automatiquement à `CORRUPT` : un bloc sous-répliqué avec une copie lisible n’est pas la même chose qu’un bloc manquant.

## 4. Cause racine

Pour ce scénario simulé, la cause est l’arrêt du conteneur DataNode demandé pour le test. La cause d’un incident de production doit être confirmée par les journaux et l’état du volume ; aucune cause réelle n’est enregistrée dans le dépôt.

**Cause réelle confirmée : [À COMPLÉTER]** — indiquer les journaux `docker compose logs datanode1`/`datanode2`, événements hôte et statut des volumes. La commande des logs doit cibler le nœud concerné, par exemple `docker compose logs datanode1 --tail 100`.

## 5. Correction appliquée

Pour une simulation d’arrêt simple, redémarrer uniquement le service arrêté ; ne pas recréer le volume :

```bash
docker compose start datanode1
docker compose logs datanode1 --tail 100
```

Si le service est encore déclaré actif mais défaillant, `docker compose restart datanode1` est une alternative contrôlée. Ne jamais utiliser `docker compose down -v` pour cette reprise : cela supprimerait aussi les volumes HDFS.

**Action réelle / résultat : [À COMPLÉTER]**.

## 6. Validation — retour à l’état HEALTHY

Après reconnexion et fin de la reconstruction éventuelle, vérifier :

```bash
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /data -files -blocks -locations
```

Critères : deux DataNodes vivants, fichiers HDFS lisibles, aucun bloc manquant/corrompu ; vérifier les copies/réplication selon le facteur configuré. Le dépôt définit le facteur 2, non 3. La durée de retour à l’état nominal dépend de la quantité de blocs et du cluster.

```text
Sortie dfsadmin après redémarrage : [À COMPLÉTER AVEC MESURE RÉELLE]
Sortie fsck après redémarrage : [À COMPLÉTER AVEC MESURE RÉELLE]
Heure de retour HEALTHY : [À COMPLÉTER AVEC MESURE RÉELLE]
```

## 7. Prévention

- Surveiller en continu les DataNodes live/dead, blocs sous-répliqués, capacité disque et journaux NameNode/DataNode ; définir une alerte opérable (seuil et destinataire à établir, aucun système d’alerte n’est livré).
- Exécuter périodiquement les vérifications `hdfs dfsadmin -report` et `hdfs fsck` sur le périmètre approprié ; consigner les sorties et tendances.
- Ne pas supprimer un volume HDFS en cours d’incident et conserver ensemble la cohérence du volume NameNode et ceux des DataNodes.
- Évaluer un facteur de réplication supérieur sur un cluster d’au moins trois DataNodes si l’objectif exige la tolérance correspondante. Le Compose présent n’a que deux DataNodes et force le facteur 2 ; ne pas annoncer une tolérance x3.
- Garder une procédure de sauvegarde/restauration du NameNode et tester les restaurations séparément.
