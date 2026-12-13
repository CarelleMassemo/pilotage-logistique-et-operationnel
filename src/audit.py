"""Pipeline execution audit table utilities (Parquet-backed)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from config import AppConfig
from spark_utils import get_logger

logger = get_logger("audit")

AUDIT_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), nullable=False),
        T.StructField("layer", T.StringType(), nullable=False),
        T.StructField("dataset", T.StringType(), nullable=False),
        T.StructField("delivery", T.StringType(), nullable=False),
        T.StructField("status", T.StringType(), nullable=False),
        T.StructField("started_at", T.TimestampType(), nullable=False),
        T.StructField("ended_at", T.TimestampType(), nullable=False),
        T.StructField("duration_sec", T.DoubleType(), nullable=False),
        T.StructField("rows_in", T.LongType(), nullable=False),
        T.StructField("rows_out", T.LongType(), nullable=False),
        T.StructField("rows_rejected", T.LongType(), nullable=False),
        T.StructField("rows_duplicated", T.LongType(), nullable=False),
        T.StructField("app_id", T.StringType(), nullable=True),
        T.StructField("master", T.StringType(), nullable=True),
        T.StructField("message", T.StringType(), nullable=True),
    ]
)


@dataclass
class AuditMetrics:
    """Counters recorded for a single dataset or pipeline run."""

    rows_in: int = 0
    rows_out: int = 0
    rows_rejected: int = 0
    rows_duplicated: int = 0
    message: str = ""


def record_audit_run(
    spark: SparkSession,
    config: AppConfig,
    *,
    layer: str,
    dataset: str,
    status: str,
    started_at: datetime,
    ended_at: datetime | None = None,
    metrics: AuditMetrics | None = None,
    run_id: str | None = None,
) -> str:
    """Append one execution audit record to the configured Parquet audit table."""
    actual_end = ended_at or datetime.now(timezone.utc)
    actual_start = started_at if started_at.tzinfo else started_at.replace(tzinfo=timezone.utc)
    if actual_end.tzinfo is None:
        actual_end = actual_end.replace(tzinfo=timezone.utc)

    duration_sec = round(max((actual_end - actual_start).total_seconds(), 0.0), 3)
    m = metrics or AuditMetrics()
    actual_run_id = run_id or str(uuid.uuid4())

    sc = spark.sparkContext
    row: dict[str, Any] = {
        "run_id": actual_run_id,
        "layer": layer,
        "dataset": dataset,
        "delivery": config.delivery,
        "status": status,
        "started_at": actual_start,
        "ended_at": actual_end,
        "duration_sec": duration_sec,
        "rows_in": int(m.rows_in),
        "rows_out": int(m.rows_out),
        "rows_rejected": int(m.rows_rejected),
        "rows_duplicated": int(m.rows_duplicated),
        "app_id": sc.applicationId,
        "master": sc.master,
        "message": m.message,
    }

    audit_df = spark.createDataFrame([row], schema=AUDIT_SCHEMA)
    audit_df.write.mode("append").parquet(config.audit_dir)
    logger.info(
        "Audit recorded | run_id=%s layer=%s dataset=%s delivery=%s status=%s rows_in=%d rows_out=%d",
        actual_run_id,
        layer,
        dataset,
        config.delivery,
        status,
        m.rows_in,
        m.rows_out,
    )
    return actual_run_id


def read_audit_runs(spark: SparkSession, config: AppConfig) -> DataFrame:
    """Read the pipeline audit table using the explicit audit schema."""
    return spark.read.schema(AUDIT_SCHEMA).parquet(config.audit_dir)
