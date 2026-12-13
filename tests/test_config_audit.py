"""Unit tests for Step 1: externalized config, logging, SparkSession, audit table, and J1 exploration."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from audit import AuditMetrics, read_audit_runs, record_audit_run
from config import PROJECT_ROOT, load_config
from explore_j1 import run_exploration
from spark_utils import build_spark_session, get_logger


def test_load_local_and_yarn_configs(monkeypatch):
    monkeypatch.delenv("APP_CONF", raising=False)
    monkeypatch.delenv("SPARK_MASTER", raising=False)

    yarn_cfg = load_config(PROJECT_ROOT / "conf" / "app.json")
    assert yarn_cfg.master is None
    assert yarn_cfg.timezone == "Europe/Paris"
    assert yarn_cfg.bronze_dir == "hdfs:///data/bronze"

    local_cfg = load_config(PROJECT_ROOT / "conf" / "app.local.json")
    assert local_cfg.master == "local[*]"
    assert local_cfg.timezone == "Europe/Paris"
    assert Path(local_cfg.input_dir).is_absolute()


def test_config_env_override_switches_master(monkeypatch):
    monkeypatch.setenv("SPARK_MASTER", "local[2]")
    monkeypatch.setenv("APP_DELIVERY", "J2")
    cfg = load_config(PROJECT_ROOT / "conf" / "app.json")
    assert cfg.master == "local[2]"
    assert cfg.delivery == "J2"


def test_logger_has_single_handler():
    logger_a = get_logger("globaltech_test_logger")
    logger_b = get_logger("globaltech_test_logger")
    assert logger_a is logger_b
    assert len(logger_a.handlers) == 1


def test_spark_session_timezone_europe_paris():
    cfg = load_config(PROJECT_ROOT / "conf" / "app.local.json")
    session = build_spark_session(cfg, app_name_suffix="unit")
    assert session.conf.get("spark.sql.session.timeZone") == "Europe/Paris"


def test_audit_table_write_and_read(spark, tmp_path):
    audit_path = str(tmp_path / "audit_runs")
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={"audit_dir": audit_path},
    )
    start = datetime(2026, 2, 1, 10, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(seconds=12.5)

    run_id = record_audit_run(
        spark,
        cfg,
        layer="bronze",
        dataset="commandes",
        status="SUCCESS",
        started_at=start,
        ended_at=end,
        metrics=AuditMetrics(
            rows_in=100,
            rows_out=95,
            rows_rejected=3,
            rows_duplicated=2,
            message="test run",
        ),
    )

    df = read_audit_runs(spark, cfg)
    rows = df.collect()
    assert len(rows) == 1
    assert rows[0]["run_id"] == run_id
    assert rows[0]["layer"] == "bronze"
    assert rows[0]["rows_in"] == 100
    assert rows[0]["rows_rejected"] == 3
    assert rows[0]["duration_sec"] == 12.5


def test_explore_j1_runs_on_sample(spark, tmp_path):
    audit_path = str(tmp_path / "audit_explore")
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={"audit_dir": audit_path},
    )
    result = run_exploration(spark, cfg, write_audit=True)

    assert result["commandes"]["summary"]["total_rows"] == 101200
    assert result["produits"]["summary"]["total_rows"] > 0
    assert result["clients"]["summary"]["total_rows"] > 0
    assert result["logs_web"]["total_rows"] == 50000
    assert read_audit_runs(spark, cfg).count() == 1
