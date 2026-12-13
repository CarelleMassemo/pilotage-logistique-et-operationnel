"""Unit and idempotence tests for Step 2: Bronze layer (Lot 2)."""

from __future__ import annotations

from pathlib import Path

import pytest

from audit import read_audit_runs
from bronze import ALL_BRONZE_DATASETS, bronze_dataset_path, run_bronze
from config import PROJECT_ROOT, load_config


def _write_sample_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def _create_mini_delivery(root: Path, delivery: str, order_ids: list[str]) -> None:
    _write_sample_csv(
        root / delivery / "commandes" / f"commandes_{delivery}.csv",
        "order_id,order_ts,customer_id,product_id,quantity,unit_price_eur,country,warehouse_id,channel,status",
        [
            f"{oid},2026-01-10T10:00:00,C0001,P00042,2,10.0,FR,WH-FR-01,web,COMPLETED"
            for oid in order_ids
        ],
    )
    _write_sample_csv(
        root / delivery / "produits" / f"produits_{delivery}.csv",
        "product_id,product_name,family,category,unit_price_eur,updated_at,extracted_at",
        ["P00042,Produit Test,Famille,Cat,10.0,2025-10-01,2026-02-01T02:00:00"],
    )
    _write_sample_csv(
        root / delivery / "clients" / f"clients_{delivery}.csv",
        "customer_id,company_name,contact_first_name,contact_last_name,email,phone,country,city,segment,created_at,updated_at",
        ["C0001,ACME,Jean,Dupont,j.dupont@acme.fr,+33102030405,FR,Paris,PME,2022-01-01,2022-01-01T10:00:00"],
    )
    logs_dir = root / delivery / "logs_web"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / f"access_{delivery}.log").write_text(
        '192.0.2.1 - - [01/Jan/2026:00:03:11 +0100] "GET / HTTP/1.1" 200 123 "-" "UA" 12\n'
        "MALFORMED_LINE_TO_KEEP_IN_BRONZE\n",
        encoding="utf-8",
    )


def test_bronze_ingestion_schema_partition_and_idempotence(spark, tmp_path):
    landing_root = tmp_path / "landing"
    _create_mini_delivery(landing_root, "J1", ["ORD1", "ORD2", "ORD2"])

    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(landing_root),
            "landing_layout": "by_delivery",
            "delivery": "J1",
            "bronze_dir": str(tmp_path / "bronze"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )

    # 1st run
    res1 = run_bronze(spark, cfg, ingestion_date="2026-01-31")
    assert set(res1.keys()) == set(ALL_BRONZE_DATASETS)
    assert res1["commandes"]["rows_partition"] == 3
    assert res1["logs_web"]["rows_partition"] == 2

    # Physical partition directory exists
    assert (Path(bronze_dataset_path(cfg, "commandes")) / "ingestion_date=2026-01-31").is_dir()

    # 2nd run on same ingestion_date -> strict idempotence (same row count, no duplicates added)
    res2 = run_bronze(spark, cfg, ingestion_date="2026-01-31")
    for ds in ALL_BRONZE_DATASETS:
        assert res2[ds]["total_bronze_rows"] == res1[ds]["total_bronze_rows"]

    cmd_df = spark.read.parquet(bronze_dataset_path(cfg, "commandes"))
    assert cmd_df.count() == 3
    for meta_col in ("ingestion_date", "delivery", "ingested_at", "source_file"):
        assert meta_col in cmd_df.columns

    # Audit has 4 datasets x 2 runs = 8 SUCCESS records
    audit_df = read_audit_runs(spark, cfg)
    assert audit_df.filter("layer = 'bronze' AND status = 'SUCCESS'").count() == 8


def test_bronze_preserves_other_ingestion_dates(spark, tmp_path):
    landing_root = tmp_path / "landing"
    _create_mini_delivery(landing_root, "J1", ["ORD1", "ORD2"])
    _create_mini_delivery(landing_root, "J2", ["ORD3", "ORD4", "ORD5"])

    cfg_j1 = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(landing_root),
            "landing_layout": "by_delivery",
            "delivery": "J1",
            "bronze_dir": str(tmp_path / "bronze"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    cfg_j2 = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(landing_root),
            "landing_layout": "by_delivery",
            "delivery": "J2",
            "bronze_dir": str(tmp_path / "bronze"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )

    run_bronze(spark, cfg_j1, datasets=("commandes",), ingestion_date="2026-01-31")
    run_bronze(spark, cfg_j2, datasets=("commandes",), ingestion_date="2026-02-28")
    # Replay J1 -> J2 partition must remain intact
    run_bronze(spark, cfg_j1, datasets=("commandes",), ingestion_date="2026-01-31")

    cmd_df = spark.read.parquet(bronze_dataset_path(cfg_j1, "commandes"))
    assert cmd_df.count() == 5


def test_bronze_records_failed_audit_when_source_missing(spark, tmp_path):
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(tmp_path / "missing_landing"),
            "landing_layout": "by_delivery",
            "delivery": "J1",
            "bronze_dir": str(tmp_path / "bronze"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    with pytest.raises(Exception):
        run_bronze(spark, cfg, datasets=("commandes",), ingestion_date="2026-01-31")

    audit_df = read_audit_runs(spark, cfg)
    assert audit_df.filter("layer = 'bronze' AND dataset = 'commandes' AND status = 'FAILED'").count() == 1


def test_bronze_j1_sample_end_to_end_idempotent(spark, tmp_path):
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "bronze_dir": str(tmp_path / "bronze"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    first = run_bronze(spark, cfg, ingestion_date="2026-01-31")
    second = run_bronze(spark, cfg, ingestion_date="2026-01-31")

    assert first["commandes"]["total_bronze_rows"] == 101200
    assert second["commandes"]["total_bronze_rows"] == 101200
    assert first["produits"]["total_bronze_rows"] == 592
    assert second["produits"]["total_bronze_rows"] == 592
    assert first["clients"]["total_bronze_rows"] == 5127
    assert second["clients"]["total_bronze_rows"] == 5127
    assert first["logs_web"]["total_bronze_rows"] == 50000
    assert second["logs_web"]["total_bronze_rows"] == 50000
