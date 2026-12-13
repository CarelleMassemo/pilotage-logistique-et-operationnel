"""Lot 2 - Ingestion Bronze.

Copie fidèle des fichiers déposés dans la zone d'atterrissage (landing) vers des fichiers Parquet,
partitionnés par date d'ingestion et par livraison. Aucune règle métier ici : le nettoyage, la
déduplication et les rejets relèvent de la couche Silver (lot 3).

Usage (depuis le conteneur spark-client) :
    scripts/submit.sh /opt/project/src/bronze_ingest.py --livraison J1
    scripts/submit.sh /opt/project/src/bronze_ingest.py --livraison J1 --ingestion-date 2026-12-13 --datasets commandes

Rejeu : relancer la même livraison avec la même date d'ingestion remplace sa partition (aucun doublon).
"""
import argparse
import sys
from datetime import date

from pyspark.sql import SparkSession, functions as F, types as T

# Colonnes des fichiers CSV, dans l'ordre du dictionnaire fourni par l'enseignant (docs/README_kit.md).
# Toutes les colonnes sont lues en texte : on ne convertit rien en Bronze.
DATASETS = {
    "commandes": {
        "format": "csv",
        "columns": ["order_id", "order_ts", "customer_id", "product_id", "quantity",
                    "unit_price_eur", "country", "warehouse_id", "channel", "status"],
    },
    "produits": {
        "format": "csv",
        "columns": ["product_id", "product_name", "family", "category", "unit_price_eur",
                    "updated_at", "extracted_at"],
    },
    "clients": {
        "format": "csv",
        "columns": ["customer_id", "company_name", "contact_first_name", "contact_last_name",
                    "email", "phone", "country", "city", "segment", "created_at", "updated_at"],
    },
    # Les logs sont du texte libre : une colonne `value` contenant la ligne telle quelle.
    "logs_web": {"format": "text"},
}

CORRUPT = "_corrupt_record"


def read_raw(spark, dataset, path):
    """Lit un jeu de données sans rien transformer ; ajoute le fichier d'origine."""
    spec = DATASETS[dataset]
    if spec["format"] == "text":
        df = spark.read.text(path)
    else:
        # Schéma explicite, toutes colonnes en texte, plus une colonne qui recueille la ligne brute
        # de tout enregistrement mal formé (nombre de champs inattendu) : rien n'est perdu.
        schema = T.StructType(
            [T.StructField(c, T.StringType()) for c in spec["columns"]]
            + [T.StructField(CORRUPT, T.StringType())]
        )
        df = (spark.read
              .option("header", True)            # chaque part a son en-tête, sauté fichier par fichier
              .option("mode", "PERMISSIVE")      # ne jamais faire échouer le job sur une ligne douteuse
              .option("columnNameOfCorruptRecord", CORRUPT)
              .schema(schema)
              .csv(path))
    return df.withColumn("_source_file", F.input_file_name())


def ingest(spark, dataset, args):
    src = f"{args.landing_dir}/{dataset}/{args.livraison}"
    dst = f"{args.bronze_dir}/{dataset}"

    df = (read_raw(spark, dataset, src)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("ingestion_date", F.lit(args.ingestion_date))
          .withColumn("livraison", F.lit(args.livraison))
          .cache())

    n_source = df.count()
    n_corrupt = df.filter(F.col(CORRUPT).isNotNull()).count() if CORRUPT in df.columns else 0

    # Écrase uniquement les partitions présentes dans ce lot (mode dynamique) : un rejeu de J1
    # remplace J1 sans toucher à J2 ni à J3.
    (df.write.mode("overwrite")
       .partitionBy("ingestion_date", "livraison")
       .parquet(dst))
    df.unpersist()

    # Contrôle : on relit ce qui vient d'être écrit pour cette partition.
    n_bronze = (spark.read.parquet(dst)
                .filter((F.col("ingestion_date") == args.ingestion_date) & (F.col("livraison") == args.livraison))
                .count())
    n_total = spark.read.parquet(dst).count()
    return {"dataset": dataset, "source": n_source, "corrompues": n_corrupt, "bronze": n_bronze, "total": n_total}


def main():
    p = argparse.ArgumentParser(description="Ingestion Bronze d'une livraison")
    p.add_argument("--livraison", required=True, help="J1, J2 ou J3")
    p.add_argument("--ingestion-date", default=date.today().isoformat(), help="AAAA-MM-JJ (défaut : aujourd'hui)")
    p.add_argument("--datasets", default=",".join(DATASETS), help="liste séparée par des virgules")
    p.add_argument("--landing-dir", default="/data/landing")
    p.add_argument("--bronze-dir", default="/data/bronze")
    args = p.parse_args()

    spark = (SparkSession.builder.appName(f"bronze-ingest-{args.livraison}")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())

    results = [ingest(spark, d.strip(), args) for d in args.datasets.split(",")]

    print(f"\nBRONZE livraison={args.livraison} ingestion_date={args.ingestion_date}")
    print(f"{'jeu':<10} {'source':>9} {'écrites':>9} {'corrompues':>11} {'total Bronze':>13}")
    ok = True
    for r in results:
        print(f"{r['dataset']:<10} {r['source']:>9} {r['bronze']:>9} {r['corrompues']:>11} {r['total']:>13}")
        ok &= r["source"] == r["bronze"]
    print("CONTROLE : " + ("OK, lignes écrites = lignes sources" if ok else "ECHEC, des lignes ont été perdues"))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()