"""Externalized configuration loader supporting local[*] and YARN execution."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONF_PATH = PROJECT_ROOT / "conf" / "app.json"
LOCAL_CONF_PATH = PROJECT_ROOT / "conf" / "app.local.json"


def _resolve_path(value: str, base_dir: Path) -> str:
    """Resolve relative local paths against project root while keeping URIs intact."""
    if not value:
        return value
    if "://" in value or value.startswith("/"):
        return value
    # On Windows, keep drive-letter absolute paths unchanged.
    if len(value) >= 2 and value[1] == ":":
        return value
    return str((base_dir / value).resolve())


@dataclass(frozen=True)
class AppConfig:
    """Typed application configuration loaded from JSON and environment overrides."""

    app_name: str
    master: str | None
    timezone: str
    input_dir: str
    delivery: str
    hdfs_landing_dir: str
    landing_layout: str
    landing_dir_capteurs: str
    output_dir: str
    bronze_dir: str
    silver_dir: str
    gold_dir: str
    rejects_dir: str
    audit_dir: str
    shuffle_partitions: int
    pseudonym_salt: str
    config_path: str

    def delivery_input_dir(self, source_name: str | None = None) -> str:
        """Return the base input directory for the configured delivery (and optional dataset)."""
        sep = "/" if "://" in self.input_dir or self.input_dir.startswith("/") else os.sep
        clean_root = self.input_dir.rstrip("/\\")
        base = f"{clean_root}{sep}{self.delivery}"
        if source_name:
            return f"{base}{sep}{source_name}"
        return base

    def landing_source_dir(self, source_name: str) -> str:
        """Return landing directory for a dataset according to HDFS or local layout."""
        base = self.hdfs_landing_dir.rstrip("/\\")
        sep = "/" if "://" in base or base.startswith("/") else os.sep
        if self.landing_layout == "by_dataset":
            return f"{base}{sep}{source_name}{sep}{self.delivery}"
        return f"{base}{sep}{self.delivery}{sep}{source_name}"


def _select_config_path(config_path: str | Path | None = None) -> Path:
    """Pick the configuration file from explicit arg, APP_CONF env var, or defaults."""
    if config_path is not None:
        return Path(config_path)

    env_conf = os.environ.get("APP_CONF")
    if env_conf:
        candidate = Path(env_conf)
        if candidate.exists():
            return candidate
        # Inside containers /opt/project/conf/app.json exists; on host fallback to repo conf.
        fallback = PROJECT_ROOT / "conf" / candidate.name
        if fallback.exists():
            return fallback
        raise FileNotFoundError(f"Configuration file specified by APP_CONF not found: {env_conf}")

    if os.environ.get("APP_ENV", "").lower() == "local":
        return LOCAL_CONF_PATH
    return DEFAULT_CONF_PATH


def load_config(
    config_path: str | Path | None = None,
    overrides: dict[str, Any] | None = None,
) -> AppConfig:
    """Load configuration from JSON with optional env and CLI overrides."""
    resolved_path = _select_config_path(config_path)
    with resolved_path.open("r", encoding="utf-8") as handle:
        raw: dict[str, Any] = json.load(handle)

    env_overrides: dict[str, Any] = {
        "master": os.environ.get("SPARK_MASTER"),
        "delivery": os.environ.get("APP_DELIVERY"),
        "input_dir": os.environ.get("APP_INPUT_DIR"),
        "output_dir": os.environ.get("APP_OUTPUT_DIR"),
        "audit_dir": os.environ.get("APP_AUDIT_DIR"),
        "pseudonym_salt": os.environ.get("GLOBALTECH_PSEUDONYM_SALT"),
    }
    for key, val in env_overrides.items():
        if val is not None and val != "":
            raw[key] = val

    if os.environ.get("SPARK_SHUFFLE_PARTITIONS"):
        raw["shuffle_partitions"] = int(os.environ["SPARK_SHUFFLE_PARTITIONS"])

    if overrides:
        for key, val in overrides.items():
            if val is not None:
                raw[key] = val

    raw_hdfs_landing = str(raw.get("hdfs_landing_dir", "/data/landing"))
    default_layout = (
        "by_dataset"
        if raw_hdfs_landing.startswith("hdfs://") or raw_hdfs_landing.rstrip("/") == "/data/landing"
        else "by_delivery"
    )
    output_dir = _resolve_path(raw.get("output_dir", "output"), PROJECT_ROOT)
    return AppConfig(
        app_name=str(raw.get("app_name", "bigdata-student-project")),
        master=raw.get("master"),
        timezone=str(raw.get("timezone", "Europe/Paris")),
        input_dir=_resolve_path(str(raw["input_dir"]), PROJECT_ROOT),
        delivery=str(raw.get("delivery", "J1")),
        hdfs_landing_dir=_resolve_path(raw_hdfs_landing, PROJECT_ROOT),
        landing_layout=str(raw.get("landing_layout", default_layout)),
        landing_dir_capteurs=_resolve_path(
            str(raw.get("landing_dir_capteurs", "/data/landing/capteurs")), PROJECT_ROOT
        ),
        output_dir=output_dir,
        bronze_dir=_resolve_path(str(raw.get("bronze_dir", f"{output_dir}/bronze")), PROJECT_ROOT),
        silver_dir=_resolve_path(str(raw.get("silver_dir", f"{output_dir}/silver")), PROJECT_ROOT),
        gold_dir=_resolve_path(str(raw.get("gold_dir", f"{output_dir}/gold")), PROJECT_ROOT),
        rejects_dir=_resolve_path(str(raw.get("rejects_dir", f"{output_dir}/rejects")), PROJECT_ROOT),
        audit_dir=_resolve_path(str(raw.get("audit_dir", f"{output_dir}/audit_runs")), PROJECT_ROOT),
        shuffle_partitions=int(raw.get("shuffle_partitions", 8)),
        pseudonym_salt=str(raw.get("pseudonym_salt", "globaltech-salt-2026")),
        config_path=str(resolved_path),
    )
