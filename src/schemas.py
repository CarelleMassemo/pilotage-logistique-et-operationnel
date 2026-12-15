"""Explicit Spark StructType schemas and business rule constants (no inferSchema)."""

from __future__ import annotations

from pyspark.sql import types as T

TIMEZONE = "Europe/Paris"

VALID_ORDER_STATUSES = ("COMPLETED", "SHIPPED", "CANCELLED", "RETURNED")
VALID_ORDER_CHANNELS = ("web", "edi", "commercial", "partenaire")

# Apache combined log format followed by response time in milliseconds.
APACHE_COMBINED_LOG_REGEX = (
    r'^(\S+)\s+(\S+)\s+(\S+)\s+\[([^\]]+)\]\s+'
    r'"([A-Z]+)\s+(\S+)\s+([^"]+)"\s+(\d{3})\s+(\S+)\s+"([^"]*)"\s+"([^"]*)"\s+(\d+)$'
)

EMAIL_REGEX = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
COUNTRY_ISO2_REGEX = r"^[A-Z]{2}$"

# Raw string schemas preserve malformed values so Silver can quarantine them with a rejection reason.
COMMANDES_RAW_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), True),
        T.StructField("order_ts", T.StringType(), True),
        T.StructField("customer_id", T.StringType(), True),
        T.StructField("product_id", T.StringType(), True),
        T.StructField("quantity", T.StringType(), True),
        T.StructField("unit_price_eur", T.StringType(), True),
        T.StructField("country", T.StringType(), True),
        T.StructField("warehouse_id", T.StringType(), True),
        T.StructField("channel", T.StringType(), True),
        T.StructField("status", T.StringType(), True),
    ]
)

PRODUITS_RAW_SCHEMA = T.StructType(
    [
        T.StructField("product_id", T.StringType(), True),
        T.StructField("product_name", T.StringType(), True),
        T.StructField("family", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("unit_price_eur", T.StringType(), True),
        T.StructField("updated_at", T.StringType(), True),
        T.StructField("extracted_at", T.StringType(), True),
    ]
)

CLIENTS_RAW_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType(), True),
        T.StructField("company_name", T.StringType(), True),
        T.StructField("contact_first_name", T.StringType(), True),
        T.StructField("contact_last_name", T.StringType(), True),
        T.StructField("email", T.StringType(), True),
        T.StructField("phone", T.StringType(), True),
        T.StructField("country", T.StringType(), True),
        T.StructField("city", T.StringType(), True),
        T.StructField("segment", T.StringType(), True),
        T.StructField("created_at", T.StringType(), True),
        T.StructField("updated_at", T.StringType(), True),
    ]
)

COMMANDES_SILVER_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), False),
        T.StructField("order_ts", T.TimestampType(), False),
        T.StructField("order_date", T.DateType(), False),
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("product_id", T.StringType(), False),
        T.StructField("quantity", T.IntegerType(), False),
        T.StructField("unit_price_eur", T.DoubleType(), False),
        T.StructField("line_amount_eur", T.DoubleType(), False),
        T.StructField("country", T.StringType(), False),
        T.StructField("warehouse_id", T.StringType(), False),
        T.StructField("channel", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("delivery", T.StringType(), True),
        T.StructField("ingestion_date", T.DateType(), True),
        T.StructField("ingested_at", T.TimestampType(), True),
        T.StructField("extra_attributes", T.StringType(), True),
    ]
)

PRODUITS_SILVER_SCHEMA = T.StructType(
    [
        T.StructField("product_sk", T.StringType(), False),
        T.StructField("product_id", T.StringType(), False),
        T.StructField("product_name", T.StringType(), False),
        T.StructField("family", T.StringType(), False),
        T.StructField("category", T.StringType(), False),
        T.StructField("unit_price_eur", T.DoubleType(), False),
        T.StructField("updated_at", T.DateType(), False),
        T.StructField("extracted_at", T.TimestampType(), False),
        T.StructField("valid_from", T.TimestampType(), False),
        T.StructField("valid_to", T.TimestampType(), True),
        T.StructField("is_current", T.BooleanType(), False),
        T.StructField("delivery", T.StringType(), True),
        T.StructField("ingestion_date", T.DateType(), True),
    ]
)

CLIENTS_SILVER_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("customer_pseudo_id", T.StringType(), False),
        T.StructField("company_name", T.StringType(), False),
        T.StructField("contact_first_name_hash", T.StringType(), False),
        T.StructField("contact_last_name_hash", T.StringType(), False),
        T.StructField("email_hash", T.StringType(), False),
        T.StructField("phone_hash", T.StringType(), True),
        T.StructField("country", T.StringType(), False),
        T.StructField("city", T.StringType(), True),
        T.StructField("segment", T.StringType(), True),
        T.StructField("created_at", T.DateType(), False),
        T.StructField("updated_at", T.TimestampType(), False),
        T.StructField("delivery", T.StringType(), True),
        T.StructField("ingestion_date", T.DateType(), True),
    ]
)

LOGS_WEB_SILVER_SCHEMA = T.StructType(
    [
        T.StructField("ip", T.StringType(), False),
        T.StructField("event_ts", T.TimestampType(), False),
        T.StructField("event_date", T.DateType(), False),
        T.StructField("method", T.StringType(), False),
        T.StructField("url", T.StringType(), False),
        T.StructField("protocol", T.StringType(), False),
        T.StructField("status_code", T.IntegerType(), False),
        T.StructField("bytes_sent", T.LongType(), True),
        T.StructField("referer", T.StringType(), True),
        T.StructField("user_agent", T.StringType(), True),
        T.StructField("response_ms", T.LongType(), False),
        T.StructField("is_error_404", T.BooleanType(), False),
        T.StructField("is_error_500", T.BooleanType(), False),
        T.StructField("delivery", T.StringType(), True),
        T.StructField("ingestion_date", T.DateType(), True),
    ]
)

REJECTS_SCHEMA = T.StructType(
    [
        T.StructField("dataset", T.StringType(), False),
        T.StructField("delivery", T.StringType(), True),
        T.StructField("ingestion_date", T.DateType(), True),
        T.StructField("rejected_at", T.TimestampType(), False),
        T.StructField("motif_rejet", T.StringType(), False),
        T.StructField("raw_payload", T.StringType(), False),
        T.StructField("source_file", T.StringType(), True),
    ]
)

DIM_CLIENTS_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("customer_pseudo_id", T.StringType(), False),
        T.StructField("company_name", T.StringType(), False),
        T.StructField("country", T.StringType(), False),
        T.StructField("city", T.StringType(), True),
        T.StructField("segment", T.StringType(), True),
        T.StructField("created_at", T.DateType(), False),
        T.StructField("updated_at", T.TimestampType(), False),
    ]
)

DIM_PRODUITS_SCHEMA = T.StructType(
    [
        T.StructField("product_sk", T.StringType(), False),
        T.StructField("product_id", T.StringType(), False),
        T.StructField("product_name", T.StringType(), False),
        T.StructField("family", T.StringType(), False),
        T.StructField("category", T.StringType(), False),
        T.StructField("catalog_unit_price_eur", T.DoubleType(), False),
        T.StructField("valid_from", T.TimestampType(), False),
        T.StructField("valid_to", T.TimestampType(), True),
        T.StructField("is_current", T.BooleanType(), False),
    ]
)

DIM_TEMPS_SCHEMA = T.StructType(
    [
        T.StructField("date_key", T.IntegerType(), False),
        T.StructField("date_jour", T.DateType(), False),
        T.StructField("annee", T.IntegerType(), False),
        T.StructField("trimestre", T.IntegerType(), False),
        T.StructField("mois", T.IntegerType(), False),
        T.StructField("annee_mois", T.StringType(), False),
        T.StructField("semaine_iso", T.IntegerType(), False),
        T.StructField("jour_mois", T.IntegerType(), False),
        T.StructField("jour_semaine", T.IntegerType(), False),
        T.StructField("is_weekend", T.BooleanType(), False),
    ]
)

FACT_COMMANDES_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType(), False),
        T.StructField("order_ts", T.TimestampType(), False),
        T.StructField("order_date", T.DateType(), False),
        T.StructField("date_key", T.IntegerType(), True),
        T.StructField("annee_mois", T.StringType(), True),
        T.StructField("customer_id", T.StringType(), False),
        T.StructField("customer_pseudo_id", T.StringType(), True),
        T.StructField("client_segment", T.StringType(), True),
        T.StructField("client_country", T.StringType(), True),
        T.StructField("product_sk", T.StringType(), True),
        T.StructField("product_id", T.StringType(), False),
        T.StructField("product_name", T.StringType(), True),
        T.StructField("family", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("country", T.StringType(), False),
        T.StructField("warehouse_id", T.StringType(), False),
        T.StructField("channel", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("quantity", T.IntegerType(), False),
        T.StructField("unit_price_eur", T.DoubleType(), False),
        T.StructField("catalog_unit_price_eur", T.DoubleType(), True),
        T.StructField("ca_total_eur", T.DoubleType(), False),
        T.StructField("price_gap_eur", T.DoubleType(), True),
        T.StructField("price_gap_pct", T.DoubleType(), True),
        T.StructField("discount_impact_eur", T.DoubleType(), True),
    ]
)
