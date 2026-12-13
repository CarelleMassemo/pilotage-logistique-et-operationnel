"""Shared SparkSession builder and structured logging utilities."""

from __future__ import annotations

import logging
import sys

from pyspark.sql import SparkSession

from config import AppConfig


def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    """Return a standardized logger without duplicating stream handlers."""
    logger = logging.getLogger(name)
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logger.setLevel(numeric_level)

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(numeric_level)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.propagate = False

    return logger


def build_spark_session(
    config: AppConfig,
    app_name_suffix: str | None = None,
) -> SparkSession:
    """Create or reuse a SparkSession configured for local[*] or YARN."""
    full_name = f"{config.app_name}-{app_name_suffix}" if app_name_suffix else config.app_name
    builder = (
        SparkSession.builder.appName(full_name)
        .config("spark.sql.session.timeZone", config.timezone)
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
    )
    # Apply master only when explicitly configured so spark-defaults.conf (yarn) prevails on cluster.
    if config.master:
        builder = builder.master(config.master)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
