# Dictionnaire des données et architecture

## Vue d’ensemble

Le schéma représente les lots documentés par le kit. Dans ce dépôt, l’échantillon disponible est J1 ; J2 et J3 sont des emplacements prévus par les scripts/configurations mais leurs fichiers de données ne sont pas présents.

```mermaid
flowchart LR
    subgraph Sources["Sources batch et événements"]
        J1["J1 présent : commandes CSV<br/>produits CSV<br/>clients CSV<br/>logs Apache"]
        J2["J2 : delta annoncé<br/>fichiers absents du dépôt"]
        J3["J3 : delta annoncé<br/>fichiers absents du dépôt"]
        CAP["Capteurs J1 JSONL<br/>event_id, sensor_id, machine_id,<br/>site, country, metric, value, unit, event_time"]
        REPLAY["tools/stream_replay.py<br/>rejeu fichier par fichier"]
    end
    subgraph Compute["Cluster Docker Compose"]
        CLI["spark-client<br/>PySpark 3.5.3"]
        YARN["YARN ResourceManager<br/>1 NodeManager, 4 Gio / 4 vcores annoncés"]
        CLI -->|"spark-submit --master yarn"| YARN
    end
    subgraph Lake["HDFS"]
        LAND["/data/landing/<jeu>/<livraison><br/>commandes, produits, clients, logs_web"]
        CAPLAND["/data/landing/capteurs"]
        BRONZE["/data/bronze/<jeu><br/>Parquet, ingestion_date"]
        SILVER["/data/silver/<jeu><br/>typé, nettoyé, historisé"]
        GOLD["/data/gold/<table><br/>dimensions, faits, 6 KPI"]
        REJECTS["/data/rejects/<jeu><br/>motif_rejet + payload"]
        AUDIT["/data/gold/audit_runs<br/>Parquet d’audit"]
        CHECK["/data/checkpoints<br/>répertoire créé, aucun job streaming consommateur dans le dépôt"]
        LOGS["/spark-logs<br/>journaux d’événements Spark"]
    end
    J1 --> LAND
    J2 -. "à fournir" .-> LAND
    J3 -. "à fournir" .-> LAND
    CAP --> REPLAY --> CAPLAND
    LAND --> BRONZE --> SILVER
    SILVER --> GOLD
    SILVER --> REJECTS
    BRONZE -. "audit" .-> AUDIT
    SILVER -. "audit" .-> AUDIT
    GOLD -. "audit" .-> AUDIT
    CLI --> BRONZE
    CLI --> SILVER
    CLI --> GOLD
    YARN --> LOGS
    LOGS --> HS["Spark History Server<br/>:18080"]
```

Les capteurs sont rejoués vers le landing, mais il n’existe pas de lecteur Spark Structured Streaming qui les consomme ni d’agrégat streaming Gold dans le code actuel. La création de `/data/checkpoints` par le script HDFS n’implique pas qu’un checkpoint soit écrit.

## Modèle en étoile Gold

```mermaid
erDiagram
    DIM_CLIENTS ||--o{ FACT_COMMANDES : "customer_id"
    DIM_TEMPS ||--o{ FACT_COMMANDES : "date_key / order_date"
    DIM_PRODUITS ||--o{ FACT_COMMANDES : "product_sk, version valide à order_ts"
    DIM_CLIENTS {
        string customer_id PK
        string customer_pseudo_id
        string company_name
        string country
        string city
        string segment
        date created_at
        timestamp updated_at
    }
    DIM_TEMPS {
        int date_key PK
        date date_jour
        int annee
        int trimestre
        int mois
        string annee_mois
        int semaine_iso
        int jour_mois
        int jour_semaine
        boolean is_weekend
    }
    DIM_PRODUITS {
        string product_sk PK
        string product_id
        string product_name
        string family
        string category
        double catalog_unit_price_eur
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    FACT_COMMANDES {
        string order_id
        timestamp order_ts
        date order_date
        int date_key FK
        string customer_id FK
        string customer_pseudo_id
        string product_sk FK
        string product_id
        string country
        string warehouse_id
        string channel
        string status
        int quantity
        double unit_price_eur
        double catalog_unit_price_eur
        double ca_total_eur
        double price_gap_eur
        double price_gap_pct
        double discount_impact_eur
    }
```

La jointure de `fact_commandes` vers `dim_produits` impose `product_id` égal et l’intervalle semi-ouvert `valid_from <= order_ts < valid_to`, avec `valid_to IS NULL` pour la version courante. L’identifiant `product_sk` est un SHA-256 de `product_id` et `valid_from`.

## Fichiers bruts

Les colonnes brutes sont conservées sous forme de chaînes dans les schémas explicites de [`src/schemas.py`](../src/schemas.py), sauf les logs lus en lignes de texte.

| Jeu / fichier | Format et colonnes | Notes |
|---|---|---|
| `commandes/commandes_<Jx>_part-*.csv` | `order_id`, `order_ts`, `customer_id`, `product_id`, `quantity`, `unit_price_eur`, `country`, `warehouse_id`, `channel`, `status` | CSV UTF-8, virgule, en-tête répété par part. `order_ts` est une heure locale sans fuseau, référencée à Europe/Paris. |
| `produits/produits_<Jx>.csv` | `product_id`, `product_name`, `family`, `category`, `unit_price_eur`, `updated_at`, `extracted_at` | Une ligne par version ; J2/J3 sont décrits comme deltas dans le kit. |
| `clients/clients_<Jx>.csv` | `customer_id`, `company_name`, `contact_first_name`, `contact_last_name`, `email`, `phone`, `country`, `city`, `segment`, `created_at`, `updated_at` | Champs texte pouvant être entre guillemets ; contient des données personnelles. |
| `logs_web/access_*.log` | Apache combined + temps de réponse final en ms | L’IP, horodatage, méthode, URL, protocole, statut, octets, referer, user-agent et durée sont extraits par expression régulière. |
| `capteurs/*.jsonl` | `event_id`, `sensor_id`, `machine_id`, `site`, `country`, `metric`, `value`, `unit`, `event_time` | JSON Lines ; l’horodatage de mesure comporte un fuseau. Le nom de fichier indique l’arrivée simulée. |

L’échantillon J1 contient 120 fichiers capteurs espacés de cinq secondes, quatre jeux batch décrits ci-dessus ; les tailles de ligne visibles ne sont pas des métriques de benchmark. Le kit indique un échantillon de commandes proche de 100 000 ; les tests du dépôt vérifient 101 200 enregistrements.

Sens des champs source : pour les commandes, les identifiants `order_id`/`customer_id`/`product_id` relient commande, client et produit ; `quantity` et `unit_price_eur` définissent le montant ligne ; `country` est le pays de livraison ISO alpha-2, `warehouse_id` l’entrepôt, `channel` le canal et `status` l’état (`COMPLETED`, `SHIPPED`, `CANCELLED`, `RETURNED`). Pour les produits, `updated_at` date le début de version catalogue et `extracted_at` l’extraction. Pour les clients, les champs nom/email/téléphone sont personnels ; `segment`, `city` et `country` décrivent le client. Pour les logs, `response_ms` est la durée de réponse finale en millisecondes. Pour les capteurs, `event_time` est l’heure de mesure, `metric` la grandeur mesurée et `value`/`unit` sa valeur et son unité.

## Couche Bronze

Écriture Parquet sous `/data/bronze/<dataset>`, partitionnée par `ingestion_date`. `src/bronze.py` traite `commandes`, `produits`, `clients` et `logs_web`. Les CSV sont lus avec schémas explicites et en-têtes ; les logs sont lus comme lignes de texte. Colonnes de traçabilité ajoutées :

- `ingestion_date` (date de partition) ;
- `delivery` (`J1`, `J2` ou `J3`) ;
- `ingested_at` (timestamp) ;
- `source_file` (chemin fourni par `input_file_name()`).

Les valeurs source mal formées sont conservées en texte pour être contrôlées dans Silver. Bronze ne crée pas de table dédiée aux capteurs.

Dans chaque répertoire Bronze CSV, les colonnes métier sont celles du schéma brut correspondant au tableau précédent, plus `ingestion_date`, `delivery`, `ingested_at`, `source_file`. Pour les logs texte, la colonne métier est `raw_line`, plus ces quatre colonnes. `extra_attributes` est créé en Silver, pas en Bronze.

## Couche Silver et Rejects

| Dataset Silver | Colonnes (types déclarés dans `schemas.py`) |
|---|---|
| `commandes` | `order_id`, `order_ts`, `order_date`, `customer_id`, `product_id`, `quantity`, `unit_price_eur`, `line_amount_eur`, `country`, `warehouse_id`, `channel`, `status`, `delivery`, `ingestion_date`, `ingested_at`, `extra_attributes` |
| `produits` | `product_sk`, `product_id`, `product_name`, `family`, `category`, `unit_price_eur`, `updated_at`, `extracted_at`, `valid_from`, `valid_to`, `is_current`, `delivery`, `ingestion_date` |
| `clients` | `customer_id`, `customer_pseudo_id`, `company_name`, `contact_first_name_hash`, `contact_last_name_hash`, `email_hash`, `phone_hash`, `country`, `city`, `segment`, `created_at`, `updated_at`, `delivery`, `ingestion_date` |
| `logs_web` | `ip`, `event_ts`, `event_date`, `method`, `url`, `protocol`, `status_code`, `bytes_sent`, `referer`, `user_agent`, `response_ms`, `is_error_404`, `is_error_500`, `delivery`, `ingestion_date` |

Types exacts Silver (conformes aux `StructType` de `src/schemas.py`) :

- `commandes` : `order_id:string`, `order_ts:timestamp`, `order_date:date`, `customer_id:string`, `product_id:string`, `quantity:int`, `unit_price_eur:double`, `line_amount_eur:double`, `country:string`, `warehouse_id:string`, `channel:string`, `status:string`, `delivery:string`, `ingestion_date:date`, `ingested_at:timestamp`, `extra_attributes:string`.
- `produits` : `product_sk:string`, `product_id:string`, `product_name:string`, `family:string`, `category:string`, `unit_price_eur:double`, `updated_at:date`, `extracted_at:timestamp`, `valid_from:timestamp`, `valid_to:timestamp nullable`, `is_current:boolean`, `delivery:string`, `ingestion_date:date`.
- `clients` : `customer_id:string`, `customer_pseudo_id:string`, `company_name:string`, `contact_first_name_hash:string`, `contact_last_name_hash:string`, `email_hash:string`, `phone_hash:string nullable`, `country:string`, `city:string nullable`, `segment:string nullable`, `created_at:date`, `updated_at:timestamp`, `delivery:string`, `ingestion_date:date`.
- `logs_web` : `ip:string`, `event_ts:timestamp`, `event_date:date`, `method:string`, `url:string`, `protocol:string`, `status_code:int`, `bytes_sent:long nullable`, `referer:string nullable`, `user_agent:string`, `response_ms:long`, `is_error_404:boolean`, `is_error_500:boolean`, `delivery:string`, `ingestion_date:date`.

Les informations sensibles des clients sont transformées avec SHA-256 salé pour les identifiants/contact, téléphone et email. Les noms en clair ne sont pas présents dans la sortie Silver ; `company_name`, `customer_id`, `city` et les attributs de segmentation restent présents. Le sel est configurable et une valeur de démonstration est actuellement commise dans `conf/app.json` : la configuration déployée doit fournir `GLOBALTECH_PSEUDONYM_SALT` plutôt que réutiliser cette valeur.

`/data/rejects/<dataset>` conserve :

| Champ | Description |
|---|---|
| `dataset` | jeu rejeté |
| `delivery`, `ingestion_date` | contexte de livraison et d’ingestion |
| `rejected_at` | heure d’écriture du rejet |
| `motif_rejet` | un ou plusieurs codes de règles en échec, séparés par `; ` |
| `raw_payload` | représentation JSON des champs bruts attendus |
| `source_file` | fichier source si disponible |

`extra_attributes` dans les commandes Silver préserve sous JSON les colonnes inattendues apparues avec l’évolution de schéma ; les colonnes attendues mais absentes sont ajoutées comme NULL.

## Couche Gold : tables et indicateurs

Tables de dimensions et fait : `dim_clients`, `dim_produits`, `dim_temps`, `fact_commandes`. Tables KPI présentes dans `src/gold.py` :

| Table | Grain / champs saillants |
|---|---|
| `kpi_ca_mensuel_pays` | `annee_mois`, `country`, nombre de commandes, quantité, CA total, panier moyen |
| `kpi_top_produits_pays` | pays/produit, commandes, quantité, CA, rang par pays (top 5 par défaut) |
| `kpi_ca_moyenne_mobile` | jour, commandes, CA jour, moyenne mobile 7 jours, CA cumulé |
| `kpi_ecart_prix_scd2` | famille/catégorie/canal, nombre d’écarts, taux, écarts min/moyen/max, impact total |
| `kpi_logs_web_erreurs_jour` | date, requêtes, 404/500/5xx, taux, latence moyenne, `alerte_incident` |
| `kpi_performance_canal_entrepot` | canal/entrepôt, commandes valides/annulées/retournées, taux correspondants, CA |

Colonnes de sortie exactes :

- `fact_commandes` : `order_id`, `order_ts`, `order_date`, `date_key`, `annee_mois`, `customer_id`, `customer_pseudo_id`, `client_segment`, `client_country`, `product_sk`, `product_id`, `product_name`, `family`, `category`, `country`, `warehouse_id`, `channel`, `status`, `quantity`, `unit_price_eur`, `catalog_unit_price_eur`, `ca_total_eur`, `price_gap_eur`, `price_gap_pct`, `discount_impact_eur`.
- `kpi_ca_mensuel_pays` : `annee_mois`, `country`, `nb_commandes`, `quantite_totale`, `ca_total_eur`, `panier_moyen_eur`.
- `kpi_top_produits_pays` : `country`, `product_id`, `product_name`, `family`, `nb_commandes`, `quantite_totale`, `ca_total_eur`, `rang_pays`.
- `kpi_ca_moyenne_mobile` : `order_date`, `nb_commandes`, `ca_jour_eur`, `ca_moy_mobile_7j_eur`, `ca_cumule_eur`.
- `kpi_ecart_prix_scd2` : `family`, `category`, `channel`, `nb_commandes`, `nb_ecarts_prix`, `taux_ecart_pct`, `ecart_unitaire_moyen_eur`, `ecart_unitaire_min_eur`, `ecart_unitaire_max_eur`, `impact_total_eur`.
- `kpi_logs_web_erreurs_jour` : `event_date`, `total_requetes`, `nb_404`, `nb_500`, `nb_5xx`, `latence_moy_ms`, `taux_404_pct`, `taux_500_pct`, `taux_5xx_pct`, `alerte_incident`.
- `kpi_performance_canal_entrepot` : `channel`, `warehouse_id`, `nb_commandes_total`, `nb_commandes_valides`, `nb_annulees`, `nb_retournees`, `taux_annulation_pct`, `taux_retour_pct`, `ca_total_eur`.

Il n’existe actuellement ni table Gold d’agrégats streaming, ni champs de fenêtre streaming dans le schéma Gold. L’implémentation ne doit pas être présentée comme livrant un tel agrégat.

## Audit des exécutions

Chemin par défaut en cluster : `/data/gold/audit_runs`, Parquet append-only. Colonnes de `src/audit.py` :

`run_id`, `layer`, `dataset`, `delivery`, `status`, `started_at`, `ended_at`, `duration_sec`, `rows_in`, `rows_out`, `rows_rejected`, `rows_duplicated`, `app_id`, `master`, `message`.

L’identifiant est généré aléatoirement à chaque écriture. Les relances ajoutent donc de nouveaux événements d’audit, même si les sorties de données sont recalculées.

Le schéma des rejets est `dataset:string`, `delivery:string nullable`, `ingestion_date:date nullable`, `rejected_at:timestamp`, `motif_rejet:string`, `raw_payload:string`, `source_file:string nullable`. Les types complets et nullabilités de Gold et d’audit sont définis par `DIM_*_SCHEMA`, `FACT_COMMANDES_SCHEMA` et `AUDIT_SCHEMA` dans les fichiers sources correspondants.
