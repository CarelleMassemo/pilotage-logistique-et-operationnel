"""Unit and integration tests for Step 3: Silver layer (Lot 3)."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import functions as F

from audit import read_audit_runs
from bronze import bronze_dataset_path, run_bronze
from config import PROJECT_ROOT, load_config
from schemas import (
    CLIENTS_SILVER_SCHEMA,
    COMMANDES_SILVER_SCHEMA,
    LOGS_WEB_SILVER_SCHEMA,
    PRODUITS_SILVER_SCHEMA,
)
from silver import rejects_dataset_path, run_silver, silver_dataset_path


def _write_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def test_silver_reconciliation_rejects_pii_and_scd2_deltas(spark, tmp_path):
    landing_root = tmp_path / "landing"

    # J1 delivery with: valid, duplicate, invalid rows + multi-version product
    _write_csv(
        landing_root / "J1" / "commandes" / "cmd_j1.csv",
        "order_id,order_ts,customer_id,product_id,quantity,unit_price_eur,country,warehouse_id,channel,status",
        [
            "ORD1,2026-01-10T10:00:00,C1,P1,3,20.0,FR,WH1,web,COMPLETED",
            "ORD1,2026-01-10T10:00:00,C1,P1,3,20.0,FR,WH1,web,COMPLETED",  # duplicate
            "ORD2,2026-01-11T12:00:00,C1,P1,2,15.0,DE,WH2,edi,CANCELLED",  # cancelled -> line_amount=0
            "ORD3,bad-ts,C1,P1,-1,10.0,FR,WH1,web,COMPLETED",  # reject (ts + qty)
        ],
    )
    _write_csv(
        landing_root / "J1" / "produits" / "prod_j1.csv",
        "product_id,product_name,family,category,unit_price_eur,updated_at,extracted_at",
        [
            "P1,Capteur A,Auto,Sensor,10.0,2025-10-01,2026-02-01T01:00:00",
            "P1,Capteur A,Auto,Sensor,12.0,2026-01-15,2026-02-01T01:05:00",
            "P1,Capteur A,Auto,Sensor,12.0,2026-01-15,2026-02-01T01:00:00",  # dup same updated_at
            "P2,Produit Invalide,Auto,Sensor,-5.0,2026-01-01,2026-02-01T01:00:00",  # reject price
        ],
    )
    _write_csv(
        landing_root / "J1" / "clients" / "cli_j1.csv",
        "customer_id,company_name,contact_first_name,contact_last_name,email,phone,country,city,segment,created_at,updated_at",
        [
            "C1,ACME SAS,Alice,Martin,Alice.Martin@acme.fr,+33601020304,fr,Lyon,PME,2022-01-01,2026-01-01T09:00:00",
            "C2,BadMail SARL,Bob,Lee,not-an-email,+33600000000,FR,Paris,PME,2022-01-01,2026-01-01T09:00:00",
        ],
    )
    logs_dir = landing_root / "J1" / "logs_web"
    logs_dir.mkdir(parents=True, exist_ok=True)
    valid_log = '192.0.2.1 - - [01/Jan/2026:10:00:00 +0100] "GET /api/v1/ok HTTP/1.1" 200 512 "-" "UA" 25'
    err_log = '192.0.2.2 - - [01/Jan/2026:10:01:00 +0100] "GET /missing HTTP/1.1" 404 0 "-" "UA" 10'
    (logs_dir / "access_j1.log").write_text(
        f"{valid_log}\n{valid_log}\n{err_log}\nBAD_LOG_LINE\n",
        encoding="utf-8",
    )

    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(landing_root),
            "landing_layout": "by_delivery",
            "delivery": "J1",
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
            "pseudonym_salt": "unit-salt",
        },
    )

    run_bronze(spark, cfg, ingestion_date="2026-01-31")
    res_j1 = run_silver(spark, cfg)

    # Equation: clean + rejected + duplicated == total
    for ds, expected in {
        "commandes": (2, 1, 1, 4),
        "produits": (2, 1, 1, 4),
        "clients": (1, 1, 0, 2),
        "logs_web": (2, 1, 1, 4),
    }.items():
        s = res_j1[ds]
        assert (s["clean"], s["rejected"], s["duplicated"], s["total"]) == expected
        assert s["clean"] + s["rejected"] + s["duplicated"] == s["total"]

    # Commandes schema & CA rule (CANCELLED -> 0.0)
    cmd_df = spark.read.parquet(silver_dataset_path(cfg, "commandes"))
    assert [(f.name, f.dataType) for f in cmd_df.schema] == [
        (f.name, f.dataType) for f in COMMANDES_SILVER_SCHEMA
    ]
    amounts = {r["order_id"]: r["line_amount_eur"] for r in cmd_df.collect()}
    assert amounts["ORD1"] == 60.0
    assert amounts["ORD2"] == 0.0

    # Rejects table with motif_rejet
    rej_cmd = spark.read.parquet(rejects_dataset_path(cfg, "commandes")).collect()
    assert len(rej_cmd) == 1
    assert "invalid_order_ts" in rej_cmd[0]["motif_rejet"]
    assert "invalid_quantity" in rej_cmd[0]["motif_rejet"]
    assert json.loads(rej_cmd[0]["raw_payload"])["order_id"] == "ORD3"

    # Clients PII pseudonymization (zero clear PII, 64-hex salted SHA-256)
    cli_df = spark.read.parquet(silver_dataset_path(cfg, "clients"))
    assert [(f.name, f.dataType) for f in cli_df.schema] == [
        (f.name, f.dataType) for f in CLIENTS_SILVER_SCHEMA
    ]
    for pii_col in ("contact_first_name", "contact_last_name", "email", "phone"):
        assert pii_col not in cli_df.columns
    cli_row = cli_df.collect()[0]
    assert len(cli_row["email_hash"]) == 64
    assert "alice.martin" not in cli_row["email_hash"]

    # Logs web schema & error flags
    logs_df = spark.read.parquet(silver_dataset_path(cfg, "logs_web"))
    assert [(f.name, f.dataType) for f in logs_df.schema] == [
        (f.name, f.dataType) for f in LOGS_WEB_SILVER_SCHEMA
    ]
    assert logs_df.filter("is_error_404 = true").count() == 1

    # SCD Type 2 J1 + J2 delta compatibility
    _write_csv(
        landing_root / "J2" / "produits" / "prod_j2.csv",
        "product_id,product_name,family,category,unit_price_eur,updated_at,extracted_at",
        ["P1,Capteur A+,Auto,Sensor,14.5,2026-02-10,2026-03-01T01:00:00"],
    )
    cfg_j2 = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "hdfs_landing_dir": str(landing_root),
            "landing_layout": "by_delivery",
            "delivery": "J2",
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    run_bronze(spark, cfg_j2, datasets=("produits",), ingestion_date="2026-02-28")
    run_silver(spark, cfg_j2, datasets=("produits",))

    prod_scd2 = spark.read.parquet(silver_dataset_path(cfg_j2, "produits")).orderBy("valid_from")
    assert [(f.name, f.dataType) for f in prod_scd2.schema] == [
        (f.name, f.dataType) for f in PRODUITS_SILVER_SCHEMA
    ]
    versions = prod_scd2.filter("product_id = 'P1'").collect()
    assert len(versions) == 3
    assert versions[0]["is_current"] is False and versions[0]["valid_to"] == versions[1]["valid_from"]
    assert versions[1]["is_current"] is False and versions[1]["valid_to"] == versions[2]["valid_from"]
    assert versions[2]["is_current"] is True and versions[2]["valid_to"] is None
    assert versions[2]["unit_price_eur"] == 14.5


def test_silver_handles_schema_evolution_between_deliveries(spark, tmp_path):
    bronze_cmd = Path(tmp_path / "bronze" / "commandes")
    # Partition J1 with base schema
    df_j1 = spark.createDataFrame(
        [("ORD1", "2026-01-10T10:00:00", "C1", "P1", "2", "10.0", "FR", "WH1", "web", "COMPLETED", "J1")],
        "order_id string, order_ts string, customer_id string, product_id string, quantity string, unit_price_eur string, country string, warehouse_id string, channel string, status string, delivery string",
    ).withColumn("ingestion_date", F.to_date(F.lit("2026-01-31")))
    df_j1.write.mode("overwrite").partitionBy("ingestion_date").parquet(str(bronze_cmd))

    # Partition J2 with an extra evolved column `priority_level`
    df_j2 = spark.createDataFrame(
        [("ORD2", "2026-02-10T10:00:00", "C1", "P1", "1", "25.0", "FR", "WH1", "edi", "SHIPPED", "J2", "EXPRESS")],
        "order_id string, order_ts string, customer_id string, product_id string, quantity string, unit_price_eur string, country string, warehouse_id string, channel string, status string, delivery string, priority_level string",
    ).withColumn("ingestion_date", F.to_date(F.lit("2026-02-28")))
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df_j2.write.mode("overwrite").partitionBy("ingestion_date").parquet(str(bronze_cmd))

    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    res = run_silver(spark, cfg, datasets=("commandes",))
    assert res["commandes"]["clean"] == 2

    out = spark.read.parquet(silver_dataset_path(cfg, "commandes")).orderBy("order_id").collect()
    assert out[0]["extra_attributes"] is None
    assert json.loads(out[1]["extra_attributes"]) == {"priority_level": "EXPRESS"}


def test_silver_j1_sample_end_to_end_reconciliation(spark, tmp_path):
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    run_bronze(spark, cfg, ingestion_date="2026-01-31")
    silver_res = run_silver(spark, cfg)

    expected_totals = {
        "commandes": 101200,
        "produits": 592,
        "clients": 5127,
        "logs_web": 50000,
    }
    for ds, expected_total in expected_totals.items():
        stats = silver_res[ds]
        assert stats["total"] == expected_total
        assert stats["clean"] + stats["rejected"] + stats["duplicated"] == stats["total"]
        assert stats["clean"] > 0

    # Verify audit records exist for all 4 Silver datasets
    audit_silver = read_audit_runs(spark, cfg).filter("layer = 'silver' AND status = 'SUCCESS'")
    assert audit_silver.count() == 4
