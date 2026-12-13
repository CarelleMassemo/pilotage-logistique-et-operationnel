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
