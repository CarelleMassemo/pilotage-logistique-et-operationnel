"""Lot 4: Gold layer star schema and 6 business KPIs (native Spark SQL functions only)."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

SRC_DIR = str(Path(__file__).resolve().parent)
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from audit import AuditMetrics, record_audit_run
from config import AppConfig, load_config
from schemas import (
    APACHE_COMBINED_LOG_REGEX,
    DIM_CLIENTS_SCHEMA,
    DIM_PRODUITS_SCHEMA,
    DIM_TEMPS_SCHEMA,
    FACT_COMMANDES_SCHEMA,
)
from silver import silver_dataset_path
from spark_utils import build_spark_session, get_logger

logger = get_logger("gold")

GOLD_TABLES = (
    "dim_clients",
    "dim_produits",
    "dim_temps",
    "fact_commandes",
    "kpi_ca_mensuel_pays",
    "kpi_top_produits_pays",
    "kpi_ca_moyenne_mobile",
    "kpi_ecart_prix_scd2",
    "kpi_logs_web_erreurs_jour",
    "kpi_performance_canal_entrepot",
)


def gold_table_path(config: AppConfig, table_name: str) -> str:
    """Return Gold Parquet output path for a star-schema table or KPI."""
    sep = "/" if "://" in config.gold_dir or config.gold_dir.startswith("/") else "\\"
    return f"{config.gold_dir.rstrip('/\\')}{sep}{table_name}"


def _project_to_schema(df: DataFrame, schema: T.StructType) -> DataFrame:
    return df.select(
        *[F.col(field.name).cast(field.dataType).alias(field.name) for field in schema.fields]
    )


def build_dim_clients(clients_silver: DataFrame) -> DataFrame:
    """Build anonymized dim_clients dimension from Silver clients."""
    df = clients_silver.select(
        "customer_id",
        "customer_pseudo_id",
        "company_name",
        "country",
        "city",
        "segment",
        "created_at",
        "updated_at",
    )
    return _project_to_schema(df, DIM_CLIENTS_SCHEMA)


def build_dim_produits(produits_silver: DataFrame) -> DataFrame:
    """Build SCD Type 2 dim_produits dimension from Silver produits."""
    df = produits_silver.select(
        F.col("product_sk"),
        F.col("product_id"),
        F.col("product_name"),
        F.col("family"),
        F.col("category"),
        F.col("unit_price_eur").alias("catalog_unit_price_eur"),
        F.col("valid_from"),
        F.col("valid_to"),
        F.col("is_current"),
    )
    return _project_to_schema(df, DIM_PRODUITS_SCHEMA)


def build_dim_temps(
    spark: SparkSession,
    commandes_silver: DataFrame,
    logs_silver: DataFrame | None = None,
) -> DataFrame:
    """Build continuous calendar dim_temps covering order dates and log dates."""
    dates_df = commandes_silver.select(F.col("order_date").alias("d"))
    if logs_silver is not None:
        dates_df = dates_df.unionByName(logs_silver.select(F.col("event_date").alias("d")))

    bounds = dates_df.agg(F.min("d").alias("min_d"), F.max("d").alias("max_d")).collect()[0]
    if bounds["min_d"] is None or bounds["max_d"] is None:
        return spark.createDataFrame([], schema=DIM_TEMPS_SCHEMA)

    spine = spark.createDataFrame([(bounds["min_d"], bounds["max_d"])], ["min_d", "max_d"]).select(
        F.explode(F.sequence(F.col("min_d"), F.col("max_d"), F.expr("INTERVAL 1 DAY"))).alias(
            "date_jour"
        )
    )

    dim_temps = spine.select(
        F.date_format(F.col("date_jour"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("date_jour"),
        F.year(F.col("date_jour")).alias("annee"),
        F.quarter(F.col("date_jour")).alias("trimestre"),
        F.month(F.col("date_jour")).alias("mois"),
        F.date_format(F.col("date_jour"), "yyyy-MM").alias("annee_mois"),
        F.weekofyear(F.col("date_jour")).alias("semaine_iso"),
        F.dayofmonth(F.col("date_jour")).alias("jour_mois"),
        F.dayofweek(F.col("date_jour")).alias("jour_semaine"),
        F.dayofweek(F.col("date_jour")).isin(1, 7).alias("is_weekend"),
    )
    return _project_to_schema(dim_temps, DIM_TEMPS_SCHEMA)


def build_fact_commandes(
    commandes_silver: DataFrame,
    dim_clients: DataFrame,
    dim_produits: DataFrame,
    dim_temps: DataFrame,
) -> DataFrame:
    """Join orders to dim_clients, dim_temps, and SCD2 dim_produits at order_ts."""
    cmd = commandes_silver.alias("cmd")
    cli = dim_clients.alias("cli")
    prod = dim_produits.alias("prod")
    dt = dim_temps.alias("dt")

    scd2_join_cond = (
        (F.col("cmd.product_id") == F.col("prod.product_id"))
        & (F.col("cmd.order_ts") >= F.col("prod.valid_from"))
        & (F.col("prod.valid_to").isNull() | (F.col("cmd.order_ts") < F.col("prod.valid_to")))
    )

    joined = (
        cmd.join(cli, F.col("cmd.customer_id") == F.col("cli.customer_id"), how="left")
        .join(prod, scd2_join_cond, how="left")
        .join(dt, F.col("cmd.order_date") == F.col("dt.date_jour"), how="left")
    )

    ca_total = F.when(
        F.col("cmd.status") != "CANCELLED",
        F.round(F.col("cmd.quantity").cast("double") * F.col("cmd.unit_price_eur"), 2),
    ).otherwise(F.lit(0.0))

    price_gap = F.round(F.col("cmd.unit_price_eur") - F.col("prod.catalog_unit_price_eur"), 2)
    price_gap_pct = (
        F.when(
            F.col("prod.catalog_unit_price_eur") > 0,
            F.round(
                ((F.col("cmd.unit_price_eur") - F.col("prod.catalog_unit_price_eur"))
                 / F.col("prod.catalog_unit_price_eur"))
                * 100.0,
                2,
            ),
        )
        .otherwise(F.lit(None).cast("double"))
    )
    discount_impact = F.when(
        F.col("cmd.status") != "CANCELLED",
        F.round(
            (F.col("cmd.unit_price_eur") - F.col("prod.catalog_unit_price_eur"))
            * F.col("cmd.quantity").cast("double"),
            2,
        ),
    ).otherwise(F.lit(0.0))

    fact = joined.select(
        F.col("cmd.order_id").alias("order_id"),
        F.col("cmd.order_ts").alias("order_ts"),
        F.col("cmd.order_date").alias("order_date"),
        F.col("dt.date_key").alias("date_key"),
        F.col("dt.annee_mois").alias("annee_mois"),
        F.col("cmd.customer_id").alias("customer_id"),
        F.col("cli.customer_pseudo_id").alias("customer_pseudo_id"),
        F.col("cli.segment").alias("client_segment"),
        F.col("cli.country").alias("client_country"),
        F.col("prod.product_sk").alias("product_sk"),
        F.col("cmd.product_id").alias("product_id"),
        F.col("prod.product_name").alias("product_name"),
        F.col("prod.family").alias("family"),
        F.col("prod.category").alias("category"),
        F.col("cmd.country").alias("country"),
        F.col("cmd.warehouse_id").alias("warehouse_id"),
        F.col("cmd.channel").alias("channel"),
        F.col("cmd.status").alias("status"),
        F.col("cmd.quantity").alias("quantity"),
        F.col("cmd.unit_price_eur").alias("unit_price_eur"),
        F.col("prod.catalog_unit_price_eur").alias("catalog_unit_price_eur"),
        ca_total.alias("ca_total_eur"),
        price_gap.alias("price_gap_eur"),
        price_gap_pct.alias("price_gap_pct"),
        discount_impact.alias("discount_impact_eur"),
    )
    return _project_to_schema(fact, FACT_COMMANDES_SCHEMA)


def compute_kpi_ca_mensuel_pays(fact_commandes: DataFrame) -> DataFrame:
    """KPI 1: Monthly revenue by country excluding CANCELLED orders."""
    return (
        fact_commandes.filter(F.col("status") != "CANCELLED")
        .groupBy("annee_mois", "country")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum("quantity").alias("quantite_totale"),
            F.round(F.sum("ca_total_eur"), 2).alias("ca_total_eur"),
            F.round(F.avg("ca_total_eur"), 2).alias("panier_moyen_eur"),
        )
        .orderBy("annee_mois", F.desc("ca_total_eur"))
    )


def compute_kpi_top_produits_pays(fact_commandes: DataFrame, top_n: int = 5) -> DataFrame:
    """KPI 2: Top N products per country ranked with Window + dense_rank."""
    agg = (
        fact_commandes.filter(F.col("status") != "CANCELLED")
        .groupBy("country", "product_id", "product_name", "family")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum("quantity").alias("quantite_totale"),
            F.round(F.sum("ca_total_eur"), 2).alias("ca_total_eur"),
        )
    )
    win = Window.partitionBy("country").orderBy(F.desc("ca_total_eur"), F.asc("product_id"))
    return (
        agg.withColumn("rang_pays", F.dense_rank().over(win))
        .filter(F.col("rang_pays") <= int(top_n))
        .orderBy("country", "rang_pays")
    )


def compute_kpi_ca_moyenne_mobile(fact_commandes: DataFrame, dim_temps: DataFrame) -> DataFrame:
    """KPI 3: Daily revenue with 7-day moving average and cumulative sum via Window."""
    valid_orders = fact_commandes.filter(F.col("status") != "CANCELLED")
    bounds = valid_orders.agg(
        F.min("order_date").alias("min_d"),
        F.max("order_date").alias("max_d"),
    ).collect()[0]

    daily_sales = valid_orders.groupBy("order_date").agg(
        F.count("*").alias("nb_commandes"),
        F.round(F.sum("ca_total_eur"), 2).alias("ca_jour_eur"),
    )

    if bounds["min_d"] is not None and bounds["max_d"] is not None:
        calendar = dim_temps.filter(
            (F.col("date_jour") >= F.lit(bounds["min_d"]))
            & (F.col("date_jour") <= F.lit(bounds["max_d"]))
        ).select(F.col("date_jour").alias("order_date"))
        daily = calendar.join(daily_sales, on="order_date", how="left").select(
            F.col("order_date"),
            F.coalesce(F.col("nb_commandes"), F.lit(0)).cast("long").alias("nb_commandes"),
            F.coalesce(F.col("ca_jour_eur"), F.lit(0.0)).alias("ca_jour_eur"),
        )
    else:
        daily = daily_sales

    win_7d = Window.orderBy("order_date").rowsBetween(-6, 0)
    win_cumul = Window.orderBy("order_date").rowsBetween(Window.unboundedPreceding, 0)

    return (
        daily.withColumn("ca_moy_mobile_7j_eur", F.round(F.avg("ca_jour_eur").over(win_7d), 2))
        .withColumn("ca_cumule_eur", F.round(F.sum("ca_jour_eur").over(win_cumul), 2))
        .orderBy("order_date")
    )


def compute_kpi_ecart_prix_scd2(fact_commandes: DataFrame) -> DataFrame:
    """KPI 4: Price variance analysis between billed price and SCD2 catalog price at order_ts."""
    base = fact_commandes.filter(
        (F.col("status") != "CANCELLED") & F.col("catalog_unit_price_eur").isNotNull()
    )
    return (
        base.groupBy("family", "category", "channel")
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum(F.when(F.abs(F.col("price_gap_eur")) > 0.01, 1).otherwise(0)).alias(
                "nb_ecarts_prix"
            ),
            F.round(
                (
                    F.sum(F.when(F.abs(F.col("price_gap_eur")) > 0.01, 1).otherwise(0))
                    / F.count("*")
                )
                * 100.0,
                2,
            ).alias("taux_ecart_pct"),
            F.round(F.avg("price_gap_eur"), 2).alias("ecart_unitaire_moyen_eur"),
            F.round(F.min("price_gap_eur"), 2).alias("ecart_unitaire_min_eur"),
            F.round(F.max("price_gap_eur"), 2).alias("ecart_unitaire_max_eur"),
            F.round(F.sum("discount_impact_eur"), 2).alias("impact_total_eur"),
        )
        .orderBy("impact_total_eur")
    )


def parse_logs_with_regexp_extract(logs_df: DataFrame) -> DataFrame:
    """Normalize logs from either Silver schema or raw Apache combined lines via regexp_extract."""
    if {"event_date", "status_code", "response_ms", "url"}.issubset(set(logs_df.columns)):
        return logs_df.withColumn(
            "url_section",
            F.regexp_extract(F.col("url"), r"^/([^/?]+)", 1),
        )

    line_col = "raw_line" if "raw_line" in logs_df.columns else "value"
    ts_raw = F.regexp_extract(F.col(line_col), APACHE_COMBINED_LOG_REGEX, 4)
    url = F.regexp_extract(F.col(line_col), APACHE_COMBINED_LOG_REGEX, 6)
    status = F.regexp_extract(F.col(line_col), APACHE_COMBINED_LOG_REGEX, 8).cast("int")
    resp_ms = F.regexp_extract(F.col(line_col), APACHE_COMBINED_LOG_REGEX, 12).cast("long")
    event_ts = F.to_timestamp(ts_raw, "dd/MMM/yyyy:HH:mm:ss Z")

    return (
        logs_df.filter(event_ts.isNotNull() & status.isNotNull())
        .select(
            F.to_date(event_ts).alias("event_date"),
            status.alias("status_code"),
            resp_ms.alias("response_ms"),
            F.regexp_extract(url, r"^/([^/?]+)", 1).alias("url_section"),
        )
    )


def compute_kpi_logs_web_erreurs_jour(logs_df: DataFrame) -> DataFrame:
    """KPI 5: Daily HTTP 404 and 500/5xx error rates and incident detection flag."""
    normalized = parse_logs_with_regexp_extract(logs_df)

    daily = normalized.groupBy("event_date").agg(
        F.count("*").alias("total_requetes"),
        F.sum(F.when(F.col("status_code") == 404, 1).otherwise(0)).alias("nb_404"),
        F.sum(F.when(F.col("status_code") == 500, 1).otherwise(0)).alias("nb_500"),
        F.sum(F.when(F.col("status_code") >= 500, 1).otherwise(0)).alias("nb_5xx"),
        F.round(F.avg("response_ms"), 2).alias("latence_moy_ms"),
    )

    with_rates = (
        daily.withColumn(
            "taux_404_pct",
            F.round((F.col("nb_404") / F.col("total_requetes")) * 100.0, 2),
        )
        .withColumn(
            "taux_500_pct",
            F.round((F.col("nb_500") / F.col("total_requetes")) * 100.0, 2),
        )
        .withColumn(
            "taux_5xx_pct",
            F.round((F.col("nb_5xx") / F.col("total_requetes")) * 100.0, 2),
        )
    )

    global_win = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    return (
        with_rates.withColumn("_avg_5xx", F.avg("taux_5xx_pct").over(global_win))
        .withColumn("_std_5xx", F.coalesce(F.stddev("taux_5xx_pct").over(global_win), F.lit(0.0)))
        .withColumn(
            "alerte_incident",
            (F.col("taux_5xx_pct") >= 2.0)
            | (F.col("taux_404_pct") >= 5.0)
            | ((F.col("_std_5xx") > 0) & (F.col("taux_5xx_pct") > F.col("_avg_5xx") + 2.0 * F.col("_std_5xx"))),
        )
        .drop("_avg_5xx", "_std_5xx")
        .orderBy("event_date")
    )


def compute_kpi_performance_canal_entrepot(fact_commandes: DataFrame) -> DataFrame:
    """KPI 6: Channel & warehouse logistics performance (revenue, cancellation & return rates)."""
    return (
        fact_commandes.groupBy("channel", "warehouse_id")
        .agg(
            F.count("*").alias("nb_commandes_total"),
            F.sum(F.when(F.col("status") != "CANCELLED", 1).otherwise(0)).alias(
                "nb_commandes_valides"
            ),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulees"),
            F.sum(F.when(F.col("status") == "RETURNED", 1).otherwise(0)).alias("nb_retournees"),
            F.round(
                (F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)) / F.count("*"))
                * 100.0,
                2,
            ).alias("taux_annulation_pct"),
            F.round(
                (F.sum(F.when(F.col("status") == "RETURNED", 1).otherwise(0)) / F.count("*"))
                * 100.0,
                2,
            ).alias("taux_retour_pct"),
            F.round(F.sum("ca_total_eur"), 2).alias("ca_total_eur"),
        )
        .orderBy(F.desc("ca_total_eur"))
    )


def _write_gold_table(
    spark: SparkSession,
    config: AppConfig,
    table_name: str,
    df: DataFrame,
    rows_in: int,
    write_audit: bool = True,
) -> dict[str, object]:
    started_at = datetime.now(timezone.utc)
    target_path = gold_table_path(config, table_name)
    try:
        df.write.mode("overwrite").parquet(target_path)
        rows_out = spark.read.parquet(target_path).count()
        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="gold",
                dataset=table_name,
                status="SUCCESS",
                started_at=started_at,
                metrics=AuditMetrics(
                    rows_in=rows_in,
                    rows_out=rows_out,
                    message=f"gold_table={table_name}",
                ),
            )
        logger.info("Gold table written | table=%s rows_in=%d rows_out=%d", table_name, rows_in, rows_out)
        return {"table": table_name, "path": target_path, "rows_in": rows_in, "rows_out": rows_out}
    except Exception as exc:
        if write_audit:
            record_audit_run(
                spark,
                config,
                layer="gold",
                dataset=table_name,
                status="FAILED",
                started_at=started_at,
                metrics=AuditMetrics(rows_in=rows_in, message=str(exc)[:500]),
            )
        logger.error("Gold table failed | table=%s error=%s", table_name, exc)
        raise


def run_gold(
    spark: SparkSession,
    config: AppConfig,
    top_n: int = 5,
    write_audit: bool = True,
    show_preview: bool = False,
) -> dict[str, dict[str, object]]:
    """Build Gold star schema and 6 KPI tables from Silver."""
    commandes_silver = spark.read.parquet(silver_dataset_path(config, "commandes"))
    produits_silver = spark.read.parquet(silver_dataset_path(config, "produits"))
    clients_silver = spark.read.parquet(silver_dataset_path(config, "clients"))
    logs_silver = spark.read.parquet(silver_dataset_path(config, "logs_web"))

    cmd_count = commandes_silver.count()
    prod_count = produits_silver.count()
    cli_count = clients_silver.count()
    logs_count = logs_silver.count()

    dim_clients = build_dim_clients(clients_silver)
    dim_produits = build_dim_produits(produits_silver)
    dim_temps = build_dim_temps(spark, commandes_silver, logs_silver)

    results: dict[str, dict[str, object]] = {}
    results["dim_clients"] = _write_gold_table(spark, config, "dim_clients", dim_clients, cli_count, write_audit)
    results["dim_produits"] = _write_gold_table(spark, config, "dim_produits", dim_produits, prod_count, write_audit)
    results["dim_temps"] = _write_gold_table(spark, config, "dim_temps", dim_temps, cmd_count + logs_count, write_audit)

    # Read persisted dimensions so fact_commandes and KPIs share clean physical lineage.
    dim_clients_p = spark.read.parquet(gold_table_path(config, "dim_clients"))
    dim_produits_p = spark.read.parquet(gold_table_path(config, "dim_produits"))
    dim_temps_p = spark.read.parquet(gold_table_path(config, "dim_temps"))

    fact_commandes = build_fact_commandes(commandes_silver, dim_clients_p, dim_produits_p, dim_temps_p)
    results["fact_commandes"] = _write_gold_table(
        spark, config, "fact_commandes", fact_commandes, cmd_count, write_audit
    )

    fact_p = spark.read.parquet(gold_table_path(config, "fact_commandes"))
    fact_count = int(results["fact_commandes"]["rows_out"])

    kpis: list[tuple[str, DataFrame, int]] = [
        ("kpi_ca_mensuel_pays", compute_kpi_ca_mensuel_pays(fact_p), fact_count),
        ("kpi_top_produits_pays", compute_kpi_top_produits_pays(fact_p, top_n=top_n), fact_count),
        ("kpi_ca_moyenne_mobile", compute_kpi_ca_moyenne_mobile(fact_p, dim_temps_p), fact_count),
        ("kpi_ecart_prix_scd2", compute_kpi_ecart_prix_scd2(fact_p), fact_count),
        ("kpi_logs_web_erreurs_jour", compute_kpi_logs_web_erreurs_jour(logs_silver), logs_count),
        ("kpi_performance_canal_entrepot", compute_kpi_performance_canal_entrepot(fact_p), fact_count),
    ]

    for kpi_name, kpi_df, rows_in in kpis:
        results[kpi_name] = _write_gold_table(spark, config, kpi_name, kpi_df, rows_in, write_audit)
        if show_preview:
            logger.info("=== Aperçu %s ===", kpi_name)
            spark.read.parquet(gold_table_path(config, kpi_name)).show(10, truncate=False)

    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Lot 4 : Couche Gold (modèle en étoile et 6 KPIs)")
    parser.add_argument("--config", default=None, help="Chemin du fichier de configuration JSON")
    parser.add_argument("--master", default=None, help="Surcharge Spark master (ex: local[*], yarn)")
    parser.add_argument("--delivery", default=None, help="Libellé livraison pour l'audit (ex: J1, J2, J3)")
    parser.add_argument("--top-n", type=int, default=5, help="Nombre de produits retenus par pays (KPI 2)")
    parser.add_argument("--preview", action="store_true", help="Afficher un aperçu des 6 KPIs")
    parser.add_argument("--no-audit", action="store_true", help="Désactiver l'écriture d'audit")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = load_config(
        config_path=args.config,
        overrides={"master": args.master, "delivery": args.delivery},
    )
    spark = build_spark_session(config, app_name_suffix="gold")
    try:
        run_gold(
            spark,
            config,
            top_n=args.top_n,
            write_audit=not args.no_audit,
            show_preview=args.preview,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
