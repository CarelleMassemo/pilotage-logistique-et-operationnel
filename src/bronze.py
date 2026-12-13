"""Lot 2: Bronze layer ingestion in partitioned Parquet with dynamic partition overwrite."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

SRC_DIR = str(Path(__file__).resolve().parent)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from audit import AuditMetrics, record_audit_run
from config import AppConfig, load_config
from schemas import CLIENTS_RAW_SCHEMA, COMMANDES_RAW_SCHEMA, PRODUITS_RAW_SCHEMA
from spark_utils import build_spark_session, get_logger

logger = get_logger("bronze")

CSV_DATASET_SCHEMAS: dict[str, T.StructType] = {
    "commandes": COMMANDES_RAW_SCHEMA,
    "produits": PRODUITS_RAW_SCHEMA,
    "clients": CLIENTS_RAW_SCHEMA,
}

ALL_BRONZE_DATASETS = ("commandes", "produits", "clients", "logs_web")


def default_ingestion_date(tz_name: str = "Europe/Paris") -> str:
    """Return today's date (YYYY-MM-DD) in the business timezone."""
    return datetime.now(ZoneInfo(tz_name)).date().isoformat()


def bronze_dataset_path(config: AppConfig, dataset: str) -> str:
    """Return the Bronze Parquet output path for a dataset."""
    sep = "/" if "://" in config.bronze_dir or config.bronze_dir.startswith("/") else "\\"
    return f"{config.bronze_dir.rstrip('/\\')}{sep}{dataset}"


def _read_raw_dataset(spark: SparkSession, config: AppConfig, dataset: str) -> DataFrame:
    """Read raw landing files with an explicit schema (zero inferSchema)."""
    source_path = config.landing_source_dir(dataset)
    if dataset in CSV_DATASET_SCHEMAS:
        return (
            spark.read.option("header", True)
            .option("quote", '"')
            .option("escape", '"')
            .option("encoding", "UTF-8")
            .schema(CSV_DATASET_SCHEMAS[dataset])
            .csv(source_path)
        )
    if dataset == "logs_web":
        return spark.read.text(source_path).select(F.col("value").alias("raw_line"))
    raise ValueError(f"Unknown Bronze dataset: {dataset}")


def _enrich_bronze_metadata(
    df: DataFrame,
    config: AppConfig,
    ingestion_date: str,
) -> DataFrame:
    """Attach Bronze technical lineage columns using native Spark functions."""
    return (
        df.withColumn("ingestion_date", F.to_date(F.lit(ingestion_date), "yyyy-MM-dd"))
        .withColumn("delivery", F.lit(config.delivery))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )


def ingest_dataset_bronze(
    spark: SparkSession,
    config: AppConfig,
    dataset: str,
    ingestion_date: str | None = None,
    write_audit: bool = True,
) -> dict[str, object]:
    """Ingest one dataset into Bronze Parquet partitioned by ingestion_date (idempotent)."""
    started_at = datetime.now(timezone.utc)
    target_date = ingestion_date or default_ingestion_date(config.timezone)
    target_path = bronze_dataset_path(config, dataset)
    source_path = config.landing_source_dir(dataset)

    logger.info(
        "Bronze ingestion start | dataset=%s delivery=%s ingestion_date=%s src=%s dst=%s",
        dataset,
        config.delivery,
        target_date,
        source_path,
        target_path,
    )

    try:
        raw_df = _read_raw_dataset(spark, config, dataset)
        rows_in = raw_df.count()
        bronze_df = _enrich_bronze_metadata(raw_df, config, target_date)

        # Dynamic partition overwrite guarantees idempotent replays per ingestion_date.
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        (
            bronze_df.write.mode("overwrite")
            .partitionBy("ingestion_date")
            .parquet(target_path)
        )

        partition_df = spark.read.parquet(target_path).filter(
            F.col("ingestion_date") == F.to_date(F.lit(target_date), "yyyy-MM-dd")
        )
        rows_partition = partition_df.count()
        total_bronze_rows = spark.read.parquet(target_path).count()

        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="bronze",
                dataset=dataset,
                status="SUCCESS",
                started_at=started_at,
                metrics=AuditMetrics(
                    rows_in=rows_in,
                    rows_out=rows_partition,
                    message=f"ingestion_date={target_date} total_bronze={total_bronze_rows}",
                ),
            )

        logger.info(
            "Bronze ingestion done | dataset=%s rows_in=%d rows_partition=%d total_bronze=%d",
            dataset,
            rows_in,
            rows_partition,
            total_bronze_rows,
        )
        return {
            "dataset": dataset,
            "ingestion_date": target_date,
            "rows_in": rows_in,
            "rows_partition": rows_partition,
            "total_bronze_rows": total_bronze_rows,
            "target_path": target_path,
        }
    except Exception as exc:
        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="bronze",
                dataset=dataset,
                status="FAILED",
                started_at=started_at,
                metrics=AuditMetrics(message=str(exc)[:500]),
            )
        logger.error("Bronze ingestion failed | dataset=%s error=%s", dataset, exc)
        raise


def run_bronze(
    spark: SparkSession,
    config: AppConfig,
    datasets: tuple[str, ...] | list[str] = ALL_BRONZE_DATASETS,
    ingestion_date: str | None = None,
    write_audit: bool = True,
) -> dict[str, dict[str, object]]:
    """Run Bronze ingestion for all requested datasets."""
    target_date = ingestion_date or default_ingestion_date(config.timezone)
    results: dict[str, dict[str, object]] = {}
    for dataset in datasets:
        results[dataset] = ingest_dataset_bronze(
            spark,
            config,
            dataset=dataset,
            ingestion_date=target_date,
            write_audit=write_audit,
        )
    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Lot 2 : Ingestion Couche Bronze Parquet")
    parser.add_argument("--config", default=None, help="Chemin du fichier de configuration JSON")
    parser.add_argument("--master", default=None, help="Surcharge Spark master (ex: local[*], yarn)")
    parser.add_argument("--delivery", default=None, help="Livraison ciblée (ex: J1, J2, J3)")
    parser.add_argument(
        "--ingestion-date",
        default=None,
        help="Date de partition YYYY-MM-DD (défaut: date courante Europe/Paris)",
    )
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=list(ALL_BRONZE_DATASETS),
        choices=list(ALL_BRONZE_DATASETS),
        help="Jeux de données à ingérer",
    )
    parser.add_argument("--no-audit", action="store_true", help="Désactiver l'écriture d'audit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = load_config(
        config_path=args.config,
        overrides={"master": args.master, "delivery": args.delivery},
    )
    spark = build_spark_session(config, app_name_suffix="bronze")
    try:
        run_bronze(
            spark,
            config,
            datasets=args.datasets,
            ingestion_date=args.ingestion_date,
            write_audit=not args.no_audit,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
