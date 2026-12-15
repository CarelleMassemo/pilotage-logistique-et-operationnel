"""Lot 3: Silver layer cleansing, rejections, deduplication, PII pseudonymization, and SCD Type 2."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

SRC_DIR = str(Path(__file__).resolve().parent)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from audit import AuditMetrics, record_audit_run
from bronze import ALL_BRONZE_DATASETS, bronze_dataset_path
from config import AppConfig, load_config
from schemas import (
    APACHE_COMBINED_LOG_REGEX,
    CLIENTS_RAW_SCHEMA,
    CLIENTS_SILVER_SCHEMA,
    COMMANDES_RAW_SCHEMA,
    COMMANDES_SILVER_SCHEMA,
    COUNTRY_ISO2_REGEX,
    EMAIL_REGEX,
    LOGS_WEB_SILVER_SCHEMA,
    PRODUITS_RAW_SCHEMA,
    PRODUITS_SILVER_SCHEMA,
    REJECTS_SCHEMA,
    VALID_ORDER_CHANNELS,
    VALID_ORDER_STATUSES,
)
from spark_utils import build_spark_session, get_logger

logger = get_logger("silver")

BRONZE_META_COLS = ("ingestion_date", "delivery", "ingested_at", "source_file")


def silver_dataset_path(config: AppConfig, dataset: str) -> str:
    """Return Silver Parquet path for a dataset."""
    sep = "/" if "://" in config.silver_dir or config.silver_dir.startswith("/") else "\\"
    return f"{config.silver_dir.rstrip('/\\')}{sep}{dataset}"


def rejects_dataset_path(config: AppConfig, dataset: str) -> str:
    """Return Rejects Parquet path for a dataset."""
    sep = "/" if "://" in config.rejects_dir or config.rejects_dir.startswith("/") else "\\"
    return f"{config.rejects_dir.rstrip('/\\')}{sep}{dataset}"


def _is_blank(col_name: str) -> Column:
    return F.col(col_name).isNull() | (F.length(F.trim(F.col(col_name))) == 0)


def _salted_sha256(col_expr: Column, salt: str) -> Column:
    """Deterministic native salted SHA-256 pseudonymization (zero Python UDF)."""
    return F.sha2(F.concat_ws(":", F.lit(salt), col_expr), 256)


def _project_to_schema(df: DataFrame, schema: T.StructType) -> DataFrame:
    """Align DataFrame columns and types strictly to an explicit StructType."""
    exprs = [
        F.col(field.name).cast(field.dataType).alias(field.name)
        for field in schema.fields
    ]
    return df.select(*exprs)


def align_bronze_schema(
    df: DataFrame,
    expected_raw_schema: T.StructType,
    dataset: str,
) -> tuple[DataFrame, list[str]]:
    """Handle schema evolution across J1/J2/J3 by adding missing columns and capturing extra ones."""
    expected_names = {f.name for f in expected_raw_schema.fields}
    allowed_names = expected_names | set(BRONZE_META_COLS)
    current_cols = set(df.columns)

    missing = [f for f in expected_raw_schema.fields if f.name not in current_cols]
    extra = sorted(c for c in df.columns if c not in allowed_names)

    if missing:
        logger.info(
            "Schema evolution [%s]: adding missing raw columns as NULL: %s",
            dataset,
            [f.name for f in missing],
        )
        for field in missing:
            df = df.withColumn(field.name, F.lit(None).cast(field.dataType))

    for meta_col, meta_type in (
        ("ingestion_date", T.DateType()),
        ("delivery", T.StringType()),
        ("ingested_at", T.TimestampType()),
        ("source_file", T.StringType()),
    ):
        if meta_col not in current_cols:
            df = df.withColumn(meta_col, F.lit(None).cast(meta_type))

    if extra:
        logger.info("Schema evolution [%s]: preserving extra columns in extra_attributes: %s", dataset, extra)
        extra_json = F.to_json(F.struct(*[F.col(c) for c in extra]))
        df = df.withColumn(
            "extra_attributes",
            F.when(extra_json == "{}", F.lit(None).cast(T.StringType())).otherwise(extra_json),
        )
    else:
        df = df.withColumn("extra_attributes", F.lit(None).cast(T.StringType()))

    return df, [f.name for f in expected_raw_schema.fields]


def _build_motif_column(rules: list[tuple[Column, str]]) -> Column:
    """Evaluate all quality rules in one pass and concatenate failing reasons."""
    reason_exprs = [
        F.when(cond, F.lit(reason)).otherwise(F.lit(None).cast(T.StringType()))
        for cond, reason in rules
    ]
    joined = F.concat_ws("; ", *reason_exprs)
    return F.when(F.length(joined) > 0, joined).otherwise(F.lit(None).cast(T.StringType()))


def _classify_single_pass(
    df: DataFrame,
    rules: list[tuple[Column, str]],
    dedup_keys: list[str],
    dedup_order_cols: list[Column],
    raw_payload_cols: list[str],
    dataset: str,
) -> tuple[DataFrame, dict[str, int]]:
    """Evaluate rejects + duplicates in one pass and enforce clean + rejects + dups == total."""
    with_motif = df.withColumn("_motif_rejet", _build_motif_column(rules))
    with_payload = with_motif.withColumn(
        "_raw_payload",
        F.to_json(F.struct(*[F.col(c) for c in raw_payload_cols])),
    )

    valid_window = Window.partitionBy(*[F.col(k) for k in dedup_keys]).orderBy(*dedup_order_cols)
    classified = with_payload.withColumn(
        "_dup_rn",
        F.when(F.col("_motif_rejet").isNull(), F.row_number().over(valid_window)).otherwise(F.lit(0)),
    ).withColumn(
        "_record_status",
        F.when(F.col("_motif_rejet").isNotNull(), F.lit("REJECT"))
        .when(F.col("_dup_rn") > 1, F.lit("DUPLICATE"))
        .otherwise(F.lit("CLEAN")),
    )

    classified.persist(StorageLevel.MEMORY_AND_DISK)
    counts_raw = {
        row["_record_status"]: int(row["cnt"])
        for row in classified.groupBy("_record_status").agg(F.count("*").alias("cnt")).collect()
    }
    clean_count = counts_raw.get("CLEAN", 0)
    rejected_count = counts_raw.get("REJECT", 0)
    duplicated_count = counts_raw.get("DUPLICATE", 0)
    total_count = clean_count + rejected_count + duplicated_count

    actual_total = classified.count()
    if total_count != actual_total:
        classified.unpersist()
        raise ValueError(
            f"Reconciliation failure for {dataset}: "
            f"{clean_count} + {rejected_count} + {duplicated_count} != {actual_total}"
        )

    stats = {
        "total": actual_total,
        "clean": clean_count,
        "rejected": rejected_count,
        "duplicated": duplicated_count,
    }
    logger.info(
        "[%s] Réconciliation Silver : propres=%d + rejets=%d + doublons=%d = %d (brut=%d)",
        dataset,
        clean_count,
        rejected_count,
        duplicated_count,
        clean_count + rejected_count + duplicated_count,
        actual_total,
    )
    return classified, stats


def _write_rejects(classified: DataFrame, config: AppConfig, dataset: str) -> None:
    """Write rejected records with motif_rejet to rejects_dir/<dataset>."""
    rejects_df = classified.filter(F.col("_record_status") == "REJECT").select(
        F.lit(dataset).alias("dataset"),
        F.col("delivery"),
        F.col("ingestion_date"),
        F.current_timestamp().alias("rejected_at"),
        F.col("_motif_rejet").alias("motif_rejet"),
        F.col("_raw_payload").alias("raw_payload"),
        F.col("source_file"),
    )
    rejects_aligned = _project_to_schema(rejects_df, REJECTS_SCHEMA)
    rejects_aligned.write.mode("overwrite").parquet(rejects_dataset_path(config, dataset))


def _transform_commandes(
    raw_df: DataFrame, config: AppConfig
) -> tuple[DataFrame, dict[str, int], DataFrame]:
    aligned, raw_cols = align_bronze_schema(raw_df, COMMANDES_RAW_SCHEMA, "commandes")

    order_ts = F.to_timestamp(F.trim(F.col("order_ts")), "yyyy-MM-dd'T'HH:mm:ss")
    qty_double = F.col("quantity").cast("double")
    qty_int = F.col("quantity").cast("int")
    unit_price = F.col("unit_price_eur").cast("double")
    country_norm = F.upper(F.trim(F.col("country")))
    channel_norm = F.lower(F.trim(F.col("channel")))
    status_norm = F.upper(F.trim(F.col("status")))

    prepared = (
        aligned.withColumn("_order_ts", order_ts)
        .withColumn("_qty_int", qty_int)
        .withColumn("_unit_price", unit_price)
        .withColumn("_country_norm", country_norm)
        .withColumn("_channel_norm", channel_norm)
        .withColumn("_status_norm", status_norm)
    )

    rules = [
        (_is_blank("order_id"), "missing_order_id"),
        (F.col("_order_ts").isNull(), "invalid_order_ts"),
        (_is_blank("customer_id"), "missing_customer_id"),
        (_is_blank("product_id"), "missing_product_id"),
        (
            qty_double.isNull() | F.col("_qty_int").isNull() | (qty_double != F.col("_qty_int").cast("double")) | (F.col("_qty_int") <= 0),
            "invalid_quantity",
        ),
        (F.col("_unit_price").isNull() | (F.col("_unit_price") <= 0), "invalid_unit_price"),
        (F.col("_country_norm").isNull() | ~F.col("_country_norm").rlike(COUNTRY_ISO2_REGEX), "invalid_country"),
        (_is_blank("warehouse_id"), "missing_warehouse_id"),
        (F.col("_channel_norm").isNull() | ~F.col("_channel_norm").isin(*VALID_ORDER_CHANNELS), "invalid_channel"),
        (F.col("_status_norm").isNull() | ~F.col("_status_norm").isin(*VALID_ORDER_STATUSES), "invalid_status"),
    ]

    classified, stats = _classify_single_pass(
        prepared,
        rules=rules,
        dedup_keys=["order_id"],
        dedup_order_cols=[
            F.col("ingested_at").desc_nulls_last(),
            F.col("_order_ts").desc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
        ],
        raw_payload_cols=raw_cols,
        dataset="commandes",
    )

    clean_df = classified.filter(F.col("_record_status") == "CLEAN").select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.col("_order_ts").alias("order_ts"),
        F.to_date(F.col("_order_ts")).alias("order_date"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.col("_qty_int").alias("quantity"),
        F.round(F.col("_unit_price"), 2).alias("unit_price_eur"),
        F.when(
            F.col("_status_norm") != "CANCELLED",
            F.round(F.col("_qty_int").cast("double") * F.col("_unit_price"), 2),
        )
        .otherwise(F.lit(0.0))
        .alias("line_amount_eur"),
        F.col("_country_norm").alias("country"),
        F.trim(F.col("warehouse_id")).alias("warehouse_id"),
        F.col("_channel_norm").alias("channel"),
        F.col("_status_norm").alias("status"),
        F.col("delivery"),
        F.col("ingestion_date"),
        F.col("ingested_at"),
        F.col("extra_attributes"),
    )

    return _project_to_schema(clean_df, COMMANDES_SILVER_SCHEMA), stats, classified


def _transform_produits(
    raw_df: DataFrame, config: AppConfig
) -> tuple[DataFrame, dict[str, int], DataFrame]:
    aligned, raw_cols = align_bronze_schema(raw_df, PRODUITS_RAW_SCHEMA, "produits")

    unit_price = F.col("unit_price_eur").cast("double")
    updated_dt = F.to_date(F.trim(F.col("updated_at")), "yyyy-MM-dd")
    extracted_ts = F.to_timestamp(F.trim(F.col("extracted_at")), "yyyy-MM-dd'T'HH:mm:ss")

    prepared = (
        aligned.withColumn("_unit_price", unit_price)
        .withColumn("_updated_dt", updated_dt)
        .withColumn("_extracted_ts", extracted_ts)
    )

    rules = [
        (_is_blank("product_id"), "missing_product_id"),
        (_is_blank("product_name"), "missing_product_name"),
        (_is_blank("family"), "missing_family"),
        (_is_blank("category"), "missing_category"),
        (F.col("_unit_price").isNull() | (F.col("_unit_price") <= 0), "invalid_unit_price"),
        (F.col("_updated_dt").isNull(), "invalid_updated_at"),
        (F.col("_extracted_ts").isNull(), "invalid_extracted_at"),
    ]

    classified, stats = _classify_single_pass(
        prepared,
        rules=rules,
        dedup_keys=["product_id", "_updated_dt"],
        dedup_order_cols=[
            F.col("_extracted_ts").desc_nulls_last(),
            F.col("ingested_at").desc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
        ],
        raw_payload_cols=raw_cols,
        dataset="produits",
    )

    # SCD Type 2 using Window/lead on updated_at (valid_from -> valid_to, is_current).
    scd_window = Window.partitionBy("product_id").orderBy(F.col("valid_from").asc())

    clean_base = classified.filter(F.col("_record_status") == "CLEAN").select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("product_name")).alias("product_name"),
        F.trim(F.col("family")).alias("family"),
        F.trim(F.col("category")).alias("category"),
        F.round(F.col("_unit_price"), 2).alias("unit_price_eur"),
        F.col("_updated_dt").alias("updated_at"),
        F.col("_extracted_ts").alias("extracted_at"),
        F.to_timestamp(F.col("_updated_dt")).alias("valid_from"),
        F.col("delivery"),
        F.col("ingestion_date"),
    )

    scd2_df = (
        clean_base.withColumn("valid_to", F.lead("valid_from").over(scd_window))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn(
            "product_sk",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("product_id"),
                    F.date_format(F.col("valid_from"), "yyyy-MM-dd HH:mm:ss"),
                ),
                256,
            ),
        )
    )

    return _project_to_schema(scd2_df, PRODUITS_SILVER_SCHEMA), stats, classified


def _transform_clients(
    raw_df: DataFrame, config: AppConfig
) -> tuple[DataFrame, dict[str, int], DataFrame]:
    aligned, raw_cols = align_bronze_schema(raw_df, CLIENTS_RAW_SCHEMA, "clients")

    country_norm = F.upper(F.trim(F.col("country")))
    email_norm = F.lower(F.trim(F.col("email")))
    created_dt = F.to_date(F.trim(F.col("created_at")), "yyyy-MM-dd")
    updated_ts = F.to_timestamp(F.trim(F.col("updated_at")), "yyyy-MM-dd'T'HH:mm:ss")

    prepared = (
        aligned.withColumn("_country_norm", country_norm)
        .withColumn("_email_norm", email_norm)
        .withColumn("_created_dt", created_dt)
        .withColumn("_updated_ts", updated_ts)
    )

    rules = [
        (_is_blank("customer_id"), "missing_customer_id"),
        (_is_blank("company_name"), "missing_company_name"),
        (_is_blank("contact_first_name"), "missing_contact_first_name"),
        (_is_blank("contact_last_name"), "missing_contact_last_name"),
        (F.col("_email_norm").isNull() | ~F.col("_email_norm").rlike(EMAIL_REGEX), "invalid_email"),
        (F.col("_country_norm").isNull() | ~F.col("_country_norm").rlike(COUNTRY_ISO2_REGEX), "invalid_country"),
        (F.col("_created_dt").isNull(), "invalid_created_at"),
        (F.col("_updated_ts").isNull(), "invalid_updated_at"),
    ]

    classified, stats = _classify_single_pass(
        prepared,
        rules=rules,
        dedup_keys=["customer_id"],
        dedup_order_cols=[
            F.col("_updated_ts").desc_nulls_last(),
            F.col("ingested_at").desc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
        ],
        raw_payload_cols=raw_cols,
        dataset="clients",
    )

    salt = config.pseudonym_salt
    clean_df = classified.filter(F.col("_record_status") == "CLEAN").select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        _salted_sha256(F.trim(F.col("customer_id")), salt).alias("customer_pseudo_id"),
        F.trim(F.col("company_name")).alias("company_name"),
        _salted_sha256(F.lower(F.trim(F.col("contact_first_name"))), salt).alias("contact_first_name_hash"),
        _salted_sha256(F.lower(F.trim(F.col("contact_last_name"))), salt).alias("contact_last_name_hash"),
        _salted_sha256(F.col("_email_norm"), salt).alias("email_hash"),
        F.when(
            _is_blank("phone"),
            F.lit(None).cast(T.StringType()),
        )
        .otherwise(_salted_sha256(F.trim(F.col("phone")), salt))
        .alias("phone_hash"),
        F.col("_country_norm").alias("country"),
        F.when(_is_blank("city"), F.lit(None).cast(T.StringType()))
        .otherwise(F.trim(F.col("city")))
        .alias("city"),
        F.when(_is_blank("segment"), F.lit("NON_RENSEIGNE"))
        .otherwise(F.trim(F.col("segment")))
        .alias("segment"),
        F.col("_created_dt").alias("created_at"),
        F.col("_updated_ts").alias("updated_at"),
        F.col("delivery"),
        F.col("ingestion_date"),
    )

    return _project_to_schema(clean_df, CLIENTS_SILVER_SCHEMA), stats, classified


def _transform_logs_web(
    raw_df: DataFrame, config: AppConfig
) -> tuple[DataFrame, dict[str, int], DataFrame]:
    if "raw_line" not in raw_df.columns and "value" in raw_df.columns:
        raw_df = raw_df.withColumnRenamed("value", "raw_line")

    for meta_col, meta_type in (
        ("ingestion_date", T.DateType()),
        ("delivery", T.StringType()),
        ("ingested_at", T.TimestampType()),
        ("source_file", T.StringType()),
    ):
        if meta_col not in raw_df.columns:
            raw_df = raw_df.withColumn(meta_col, F.lit(None).cast(meta_type))

    parsed = (
        raw_df.withColumn("_ip", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 1))
        .withColumn("_ts_raw", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 4))
        .withColumn("_method", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 5))
        .withColumn("_url", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 6))
        .withColumn("_protocol", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 7))
        .withColumn("_status_code", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 8).cast("int"))
        .withColumn("_bytes_raw", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 9))
        .withColumn("_referer", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 10))
        .withColumn("_user_agent", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 11))
        .withColumn("_response_ms", F.regexp_extract(F.col("raw_line"), APACHE_COMBINED_LOG_REGEX, 12).cast("long"))
        .withColumn("_event_ts", F.to_timestamp(F.col("_ts_raw"), "dd/MMM/yyyy:HH:mm:ss Z"))
    )

    rules = [
        (_is_blank("raw_line") | (F.col("_ip") == ""), "invalid_apache_log_format"),
        ((F.col("_ip") != "") & F.col("_event_ts").isNull(), "invalid_log_timestamp"),
        (
            (F.col("_ip") != "") & (F.col("_status_code").isNull() | (F.col("_status_code") < 100) | (F.col("_status_code") > 599)),
            "invalid_http_status",
        ),
        ((F.col("_ip") != "") & (F.col("_response_ms").isNull() | (F.col("_response_ms") < 0)), "invalid_response_ms"),
    ]

    classified, stats = _classify_single_pass(
        parsed,
        rules=rules,
        dedup_keys=["raw_line"],
        dedup_order_cols=[
            F.col("ingested_at").desc_nulls_last(),
            F.col("source_file").asc_nulls_last(),
        ],
        raw_payload_cols=["raw_line"],
        dataset="logs_web",
    )

    clean_df = classified.filter(F.col("_record_status") == "CLEAN").select(
        F.col("_ip").alias("ip"),
        F.col("_event_ts").alias("event_ts"),
        F.to_date(F.col("_event_ts")).alias("event_date"),
        F.col("_method").alias("method"),
        F.col("_url").alias("url"),
        F.col("_protocol").alias("protocol"),
        F.col("_status_code").alias("status_code"),
        F.when(F.col("_bytes_raw") == "-", F.lit(None).cast(T.LongType()))
        .otherwise(F.col("_bytes_raw").cast("long"))
        .alias("bytes_sent"),
        F.when(F.col("_referer") == "-", F.lit(None).cast(T.StringType()))
        .otherwise(F.col("_referer"))
        .alias("referer"),
        F.col("_user_agent").alias("user_agent"),
        F.col("_response_ms").alias("response_ms"),
        (F.col("_status_code") == 404).alias("is_error_404"),
        (F.col("_status_code") >= 500).alias("is_error_500"),
        F.col("delivery"),
        F.col("ingestion_date"),
    )

    return _project_to_schema(clean_df, LOGS_WEB_SILVER_SCHEMA), stats, classified


TransformFn = Callable[[DataFrame, AppConfig], tuple[DataFrame, dict[str, int], DataFrame]]

DATASET_TRANSFORMS: dict[str, TransformFn] = {
    "commandes": _transform_commandes,
    "produits": _transform_produits,
    "clients": _transform_clients,
    "logs_web": _transform_logs_web,
}


def process_dataset_silver(
    spark: SparkSession,
    config: AppConfig,
    dataset: str,
    write_audit: bool = True,
) -> dict[str, object]:
    """Read Bronze Parquet (mergeSchema), apply Silver rules, write Silver + Rejects, and audit."""
    if dataset not in DATASET_TRANSFORMS:
        raise ValueError(f"Unknown Silver dataset: {dataset}")

    started_at = datetime.now(timezone.utc)
    bronze_path = bronze_dataset_path(config, dataset)
    silver_path = silver_dataset_path(config, dataset)
    classified: DataFrame | None = None

    try:
        # mergeSchema supports J1/J2/J3 schema evolution across Bronze ingestion partitions.
        raw_df = spark.read.option("mergeSchema", "true").parquet(bronze_path)
        clean_df, stats, classified = DATASET_TRANSFORMS[dataset](raw_df, config)

        clean_df.write.mode("overwrite").parquet(silver_path)
        _write_rejects(classified, config, dataset)

        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="silver",
                dataset=dataset,
                status="SUCCESS",
                started_at=started_at,
                metrics=AuditMetrics(
                    rows_in=stats["total"],
                    rows_out=stats["clean"],
                    rows_rejected=stats["rejected"],
                    rows_duplicated=stats["duplicated"],
                    message="reconciliation_ok: clean+rejects+dups==total",
                ),
            )

        return {
            "dataset": dataset,
            "silver_path": silver_path,
            "rejects_path": rejects_dataset_path(config, dataset),
            **stats,
        }
    except Exception as exc:
        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="silver",
                dataset=dataset,
                status="FAILED",
                started_at=started_at,
                metrics=AuditMetrics(message=str(exc)[:500]),
            )
        logger.error("Silver processing failed | dataset=%s error=%s", dataset, exc)
        raise
    finally:
        if classified is not None:
            classified.unpersist()


def run_silver(
    spark: SparkSession,
    config: AppConfig,
    datasets: tuple[str, ...] | list[str] = ALL_BRONZE_DATASETS,
    write_audit: bool = True,
) -> dict[str, dict[str, object]]:
    """Run Silver transformation for all requested datasets."""
    results: dict[str, dict[str, object]] = {}
    for dataset in datasets:
        results[dataset] = process_dataset_silver(
            spark,
            config,
            dataset=dataset,
            write_audit=write_audit,
        )
    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Lot 3 : Couche Silver (qualité, rejets, PII, SCD2)")
    parser.add_argument("--config", default=None, help="Chemin du fichier de configuration JSON")
    parser.add_argument("--master", default=None, help="Surcharge Spark master (ex: local[*], yarn)")
    parser.add_argument("--delivery", default=None, help="Libellé livraison pour l'audit (ex: J1, J2, J3)")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=list(ALL_BRONZE_DATASETS),
        choices=list(ALL_BRONZE_DATASETS),
        help="Jeux de données à transformer",
    )
    parser.add_argument("--no-audit", action="store_true", help="Désactiver l'écriture d'audit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = load_config(
        config_path=args.config,
        overrides={"master": args.master, "delivery": args.delivery},
    )
    spark = build_spark_session(config, app_name_suffix="silver")
    try:
        run_silver(spark, config, datasets=args.datasets, write_audit=not args.no_audit)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
