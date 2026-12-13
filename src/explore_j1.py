"""Quick data quality & skew exploration script for J1 sample datasets (zero Python UDFs)."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Ensure src/ is importable whether launched via `python src/explore_j1.py` or `spark-submit`.
SRC_DIR = str(Path(__file__).resolve().parent)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from audit import AuditMetrics, read_audit_runs, record_audit_run
from config import AppConfig, load_config
from schemas import (
    APACHE_COMBINED_LOG_REGEX,
    CLIENTS_RAW_SCHEMA,
    COMMANDES_RAW_SCHEMA,
    COUNTRY_ISO2_REGEX,
    EMAIL_REGEX,
    PRODUITS_RAW_SCHEMA,
    VALID_ORDER_CHANNELS,
    VALID_ORDER_STATUSES,
)
from spark_utils import build_spark_session, get_logger

logger = get_logger("explore_j1")


def _is_blank(col_name: str):
    return F.col(col_name).isNull() | (F.length(F.trim(F.col(col_name))) == 0)


def _summarize_nulls_and_duplicates(
    df: DataFrame,
    dataset_name: str,
    key_cols: list[str],
) -> dict[str, object]:
    """Compute schema, row count, null/blank counts per column, and duplicate counts."""
    total_rows = df.count()

    null_exprs = [
        F.sum(F.when(_is_blank(col_name), 1).otherwise(0)).alias(col_name)
        for col_name in df.columns
    ]
    null_row = df.agg(*null_exprs).collect()[0].asDict() if total_rows > 0 else {}

    exact_distinct = df.dropDuplicates().count()
    exact_dups = total_rows - exact_distinct

    key_distinct = df.dropDuplicates(key_cols).count() if key_cols else exact_distinct
    key_dups = total_rows - key_distinct

    logger.info("=== [%s] Colonnes & Types ===", dataset_name)
    for col_name, dtype in df.dtypes:
        logger.info("  - %-22s : %s (null/vide: %s)", col_name, dtype, null_row.get(col_name, 0))

    logger.info(
        "[%s] Total=%d | Doublons exacts=%d | Doublons sur clé %s=%d",
        dataset_name,
        total_rows,
        exact_dups,
        key_cols,
        key_dups,
    )
    return {
        "total_rows": total_rows,
        "null_counts": null_row,
        "exact_dups": exact_dups,
        "key_dups": key_dups,
    }


def _check_commandes_anomalies(df: DataFrame) -> dict[str, int]:
    """Detect format and domain anomalies on raw commandes using native Spark SQL functions."""
    qty_num = F.col("quantity").cast("double")
    qty_int = F.col("quantity").cast("int")
    price_num = F.col("unit_price_eur").cast("double")
    parsed_ts = F.to_timestamp(F.trim(F.col("order_ts")), "yyyy-MM-dd'T'HH:mm:ss")

    agg_row = df.agg(
        F.sum(F.when(parsed_ts.isNull(), 1).otherwise(0)).alias("invalid_order_ts"),
        F.sum(
            F.when(
                qty_num.isNull() | (qty_num != qty_int.cast("double")) | (qty_int <= 0),
                1,
            ).otherwise(0)
        ).alias("invalid_quantity"),
        F.sum(F.when(price_num.isNull() | (price_num <= 0), 1).otherwise(0)).alias(
            "invalid_unit_price"
        ),
        F.sum(
            F.when(
                ~F.upper(F.trim(F.col("country"))).rlike(COUNTRY_ISO2_REGEX)
                | F.col("country").isNull(),
                1,
            ).otherwise(0)
        ).alias("invalid_country"),
        F.sum(
            F.when(~F.upper(F.trim(F.col("status"))).isin(*VALID_ORDER_STATUSES), 1).otherwise(0)
        ).alias("invalid_status"),
        F.sum(
            F.when(~F.lower(F.trim(F.col("channel"))).isin(*VALID_ORDER_CHANNELS), 1).otherwise(0)
        ).alias("invalid_channel"),
        F.sum(
            F.when(
                _is_blank("order_id") | _is_blank("customer_id") | _is_blank("product_id"), 1
            ).otherwise(0)
        ).alias("missing_fk_or_pk"),
    ).collect()[0]

    anomalies = {k: int(v or 0) for k, v in agg_row.asDict().items()}
    logger.info("[commandes] Anomalies de format : %s", anomalies)
    return anomalies


def _check_produits_anomalies(df: DataFrame) -> dict[str, int]:
    """Detect format and domain anomalies on raw produits."""
    price_num = F.col("unit_price_eur").cast("double")
    updated_dt = F.to_date(F.trim(F.col("updated_at")), "yyyy-MM-dd")
    extracted_ts = F.to_timestamp(F.trim(F.col("extracted_at")), "yyyy-MM-dd'T'HH:mm:ss")

    agg_row = df.agg(
        F.sum(F.when(price_num.isNull() | (price_num <= 0), 1).otherwise(0)).alias(
            "invalid_unit_price"
        ),
        F.sum(F.when(updated_dt.isNull(), 1).otherwise(0)).alias("invalid_updated_at"),
        F.sum(F.when(extracted_ts.isNull(), 1).otherwise(0)).alias("invalid_extracted_at"),
        F.sum(F.when(_is_blank("product_id") | _is_blank("product_name"), 1).otherwise(0)).alias(
            "missing_product_id_or_name"
        ),
    ).collect()[0]

    anomalies = {k: int(v or 0) for k, v in agg_row.asDict().items()}
    logger.info("[produits] Anomalies de format : %s", anomalies)
    return anomalies


def _check_clients_anomalies(df: DataFrame) -> dict[str, int]:
    """Detect format and domain anomalies on raw clients."""
    created_dt = F.to_date(F.trim(F.col("created_at")), "yyyy-MM-dd")
    updated_ts = F.to_timestamp(F.trim(F.col("updated_at")), "yyyy-MM-dd'T'HH:mm:ss")

    agg_row = df.agg(
        F.sum(
            F.when(
                F.col("email").isNull() | ~F.trim(F.col("email")).rlike(EMAIL_REGEX),
                1,
            ).otherwise(0)
        ).alias("invalid_email"),
        F.sum(
            F.when(
                F.col("country").isNull()
                | ~F.upper(F.trim(F.col("country"))).rlike(COUNTRY_ISO2_REGEX),
                1,
            ).otherwise(0)
        ).alias("invalid_country"),
        F.sum(F.when(created_dt.isNull(), 1).otherwise(0)).alias("invalid_created_at"),
        F.sum(F.when(updated_ts.isNull(), 1).otherwise(0)).alias("invalid_updated_at"),
        F.sum(F.when(_is_blank("customer_id"), 1).otherwise(0)).alias("missing_customer_id"),
    ).collect()[0]

    anomalies = {k: int(v or 0) for k, v in agg_row.asDict().items()}
    logger.info("[clients] Anomalies de format : %s", anomalies)
    return anomalies


def _explore_logs_web(df_raw: DataFrame) -> dict[str, object]:
    """Parse Apache combined logs with trailing response_ms using regexp_extract only."""
    total_rows = df_raw.count()
    parsed = df_raw.select(
        F.col("value"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 1).alias("ip"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 4).alias("timestamp_raw"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 6).alias("url"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 8).cast("int").alias("status"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 9).alias("bytes_raw"),
        F.regexp_extract(F.col("value"), APACHE_COMBINED_LOG_REGEX, 12)
        .cast("long")
        .alias("response_ms"),
    )

    logger.info("=== [logs_web] Colonnes & Types (brut -> parsé) ===")
    for col_name, dtype in parsed.dtypes:
        logger.info("  - %-16s : %s", col_name, dtype)

    exact_dups = total_rows - df_raw.dropDuplicates().count()
    anomalies_row = parsed.agg(
        F.sum(F.when(F.col("ip") == "", 1).otherwise(0)).alias("unmatched_lines"),
        F.sum(F.when(F.col("status") == 404, 1).otherwise(0)).alias("http_404"),
        F.sum(F.when(F.col("status") >= 500, 1).otherwise(0)).alias("http_5xx"),
        F.sum(F.when(F.col("bytes_raw") == "-", 1).otherwise(0)).alias("dash_bytes"),
    ).collect()[0]
    stats = {k: int(v or 0) for k, v in anomalies_row.asDict().items()}

    logger.info(
        "[logs_web] Total=%d | Doublons exacts=%d | Anomalies/HTTP=%s",
        total_rows,
        exact_dups,
        stats,
    )
    return {"total_rows": total_rows, "exact_dups": exact_dups, "stats": stats}


def _analyze_product_skew(commandes_df: DataFrame, total_rows: int) -> None:
    """Display product_id distribution and skewness indicators on commandes."""
    dist_df = (
        commandes_df.groupBy("product_id")
        .agg(F.count("*").alias("order_count"))
        .withColumn("pct_total", F.round((F.col("order_count") / F.lit(max(total_rows, 1))) * 100.0, 2))
    )

    summary = dist_df.agg(
        F.count("*").alias("distinct_products"),
        F.min("order_count").alias("min_orders"),
        F.expr("percentile_approx(order_count, 0.5)").alias("p50_orders"),
        F.expr("percentile_approx(order_count, 0.95)").alias("p95_orders"),
        F.expr("percentile_approx(order_count, 0.99)").alias("p99_orders"),
        F.max("order_count").alias("max_orders"),
        F.round(F.avg("order_count"), 2).alias("avg_orders"),
    ).collect()[0]

    p50 = max(float(summary["p50_orders"] or 1), 1.0)
    max_orders = float(summary["max_orders"] or 0)
    skew_ratio = round(max_orders / p50, 2)

    logger.info("=== [commandes] Distribution product_id (Data Skew) ===")
    logger.info(
        "Produits distincts=%s | min=%s | p50=%s | p95=%s | p99=%s | max=%s | avg=%s | ratio(max/p50)=%.2fx",
        summary["distinct_products"],
        summary["min_orders"],
        summary["p50_orders"],
        summary["p95_orders"],
        summary["p99_orders"],
        summary["max_orders"],
        summary["avg_orders"],
        skew_ratio,
    )
    logger.info("Top 10 product_id les plus fréquents :")
    for row in dist_df.orderBy(F.desc("order_count")).limit(10).collect():
        logger.info(
            "  - %-10s : %8d commandes (%.2f %%)",
            row["product_id"],
            row["order_count"],
            row["pct_total"],
        )


def run_exploration(
    spark: SparkSession,
    config: AppConfig,
    write_audit: bool = True,
) -> dict[str, object]:
    """Run full J1 data exploration across commandes, produits, clients, and logs_web."""
    started_at = datetime.now(timezone.utc)
    logger.info("Démarrage exploration %s depuis %s (master=%s)", config.delivery, config.input_dir, spark.sparkContext.master)

    commandes_df = (
        spark.read.option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .schema(COMMANDES_RAW_SCHEMA)
        .csv(config.delivery_input_dir("commandes"))
    )
    produits_df = (
        spark.read.option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .schema(PRODUITS_RAW_SCHEMA)
        .csv(config.delivery_input_dir("produits"))
    )
    clients_df = (
        spark.read.option("header", True)
        .option("quote", '"')
        .option("escape", '"')
        .schema(CLIENTS_RAW_SCHEMA)
        .csv(config.delivery_input_dir("clients"))
    )
    logs_df = spark.read.text(config.delivery_input_dir("logs_web"))

    cmd_summary = _summarize_nulls_and_duplicates(commandes_df, "commandes", ["order_id"])
    cmd_anomalies = _check_commandes_anomalies(commandes_df)
    _analyze_product_skew(commandes_df, int(cmd_summary["total_rows"]))

    prod_summary = _summarize_nulls_and_duplicates(produits_df, "produits", ["product_id", "updated_at"])
    prod_anomalies = _check_produits_anomalies(produits_df)

    cli_summary = _summarize_nulls_and_duplicates(clients_df, "clients", ["customer_id"])
    cli_anomalies = _check_clients_anomalies(clients_df)

    logs_summary = _explore_logs_web(logs_df)

    total_rows_in = (
        int(cmd_summary["total_rows"])
        + int(prod_summary["total_rows"])
        + int(cli_summary["total_rows"])
        + int(logs_summary["total_rows"])
    )

    if write_audit:
        record_audit_run(
            spark,
            config,
            layer="explore",
            dataset="all_j1",
            status="SUCCESS",
            started_at=started_at,
            metrics=AuditMetrics(
                rows_in=total_rows_in,
                rows_out=total_rows_in,
                message="Exploration initiale J1 terminée",
            ),
        )
        audit_count = read_audit_runs(spark, config).count()
        logger.info("Table d'audit (%s) : %d exécution(s) enregistrée(s).", config.audit_dir, audit_count)

    return {
        "commandes": {"summary": cmd_summary, "anomalies": cmd_anomalies},
        "produits": {"summary": prod_summary, "anomalies": prod_anomalies},
        "clients": {"summary": cli_summary, "anomalies": cli_anomalies},
        "logs_web": logs_summary,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit et exploration rapide des données J1")
    parser.add_argument("--config", default=None, help="Chemin du fichier de configuration JSON")
    parser.add_argument("--master", default=None, help="Surcharge Spark master (ex: local[*], yarn)")
    parser.add_argument("--delivery", default=None, help="Livraison ciblée (ex: J1)")
    parser.add_argument("--no-audit", action="store_true", help="Ne pas écrire dans la table d'audit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = load_config(
        config_path=args.config,
        overrides={"master": args.master, "delivery": args.delivery},
    )
    spark = build_spark_session(config, app_name_suffix="explore")
    try:
        run_exploration(spark, config, write_audit=not args.no_audit)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
