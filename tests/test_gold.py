"""Unit and integration tests for Step 4: Gold star schema and 6 KPIs (Lot 4)."""

from __future__ import annotations

from pathlib import Path

from audit import read_audit_runs
from bronze import run_bronze
from config import PROJECT_ROOT, load_config
from gold import (
    GOLD_TABLES,
    compute_kpi_logs_web_erreurs_jour,
    gold_table_path,
    run_gold,
)
from silver import run_silver


def _write_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def test_gold_star_schema_scd2_join_and_6_kpis(spark, tmp_path):
    landing_root = tmp_path / "landing"

    # P1 has 2 SCD2 versions: 10.0 from 2026-01-01, 15.0 from 2026-01-15
    _write_csv(
        landing_root / "J1" / "produits" / "prod.csv",
        "product_id,product_name,family,category,unit_price_eur,updated_at,extracted_at",
        [
            "P1,Capteur Pro,Auto,Sensor,10.0,2026-01-01,2026-02-01T01:00:00",
            "P1,Capteur Pro,Auto,Sensor,15.0,2026-01-15,2026-02-01T01:00:00",
            "P2,Relais,Elec,Switch,20.0,2026-01-01,2026-02-01T01:00:00",
        ],
    )
    _write_csv(
        landing_root / "J1" / "clients" / "cli.csv",
        "customer_id,company_name,contact_first_name,contact_last_name,email,phone,country,city,segment,created_at,updated_at",
        ["C1,ACME,Jean,Dupont,j@acme.fr,+33102030405,FR,Paris,PME,2022-01-01,2026-01-01T08:00:00"],
    )
    _write_csv(
        landing_root / "J1" / "commandes" / "cmd.csv",
        "order_id,order_ts,customer_id,product_id,quantity,unit_price_eur,country,warehouse_id,channel,status",
        [
            # Before 2026-01-15 -> catalog price should be 10.0 (billed 9.0 -> gap -1.0)
            "ORD1,2026-01-10T10:00:00,C1,P1,2,9.0,FR,WH-FR-01,web,COMPLETED",
            # On/after 2026-01-15 -> catalog price should be 15.0 (billed 15.0 -> gap 0.0)
            "ORD2,2026-01-15T09:00:00,C1,P1,4,15.0,FR,WH-FR-01,edi,COMPLETED",
            # Cancelled -> ca_total_eur must be 0.0
            "ORD3,2026-01-16T11:00:00,C1,P2,5,20.0,FR,WH-FR-01,web,CANCELLED",
            # Returned -> counts in CA (not cancelled) and return rate
            "ORD4,2026-01-16T12:00:00,C1,P2,1,20.0,DE,WH-DE-01,web,RETURNED",
        ],
    )
    logs_dir = landing_root / "J1" / "logs_web"
    logs_dir.mkdir(parents=True, exist_ok=True)
    (logs_dir / "access.log").write_text(
        "\n".join(
            [
                '192.0.2.1 - - [10/Jan/2026:10:00:00 +0100] "GET / HTTP/1.1" 200 100 "-" "UA" 20',
                '192.0.2.1 - - [10/Jan/2026:10:01:00 +0100] "GET /ok HTTP/1.1" 200 100 "-" "UA" 30',
                # Incident day 11/Jan: 1x 404 + 1x 500 out of 2 requests -> 50% 404 & 50% 500
                '192.0.2.2 - - [11/Jan/2026:10:00:00 +0100] "GET /bad HTTP/1.1" 404 0 "-" "UA" 15',
                '192.0.2.3 - - [11/Jan/2026:10:01:00 +0100] "GET /err HTTP/1.1" 500 0 "-" "UA" 250',
            ]
        )
        + "\n",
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
            "gold_dir": str(tmp_path / "gold"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )

    run_bronze(spark, cfg, ingestion_date="2026-01-31")
    run_silver(spark, cfg)
    gold_res = run_gold(spark, cfg, top_n=1)

    assert set(gold_res.keys()) == set(GOLD_TABLES)

    # Verify SCD2 temporal join + CA rule on fact_commandes
    fact_rows = {
        r["order_id"]: r
        for r in spark.read.parquet(gold_table_path(cfg, "fact_commandes")).collect()
    }
    assert fact_rows["ORD1"]["catalog_unit_price_eur"] == 10.0
    assert fact_rows["ORD1"]["price_gap_eur"] == -1.0
    assert fact_rows["ORD1"]["discount_impact_eur"] == -2.0
    assert fact_rows["ORD1"]["ca_total_eur"] == 18.0

    assert fact_rows["ORD2"]["catalog_unit_price_eur"] == 15.0
    assert fact_rows["ORD2"]["price_gap_eur"] == 0.0
    assert fact_rows["ORD2"]["ca_total_eur"] == 60.0

    assert fact_rows["ORD3"]["ca_total_eur"] == 0.0  # CANCELLED

    # KPI 1: CA mensuel & pays (FR = 18 + 60 = 78.0, DE = 20.0)
    kpi1 = {
        r["country"]: r["ca_total_eur"]
        for r in spark.read.parquet(gold_table_path(cfg, "kpi_ca_mensuel_pays")).collect()
    }
    assert kpi1 == {"FR": 78.0, "DE": 20.0}

    # KPI 2: Top N=1 product per country
    kpi2 = {
        r["country"]: r["product_id"]
        for r in spark.read.parquet(gold_table_path(cfg, "kpi_top_produits_pays")).collect()
    }
    assert kpi2 == {"FR": "P1", "DE": "P2"}

    # KPI 3: Continuous calendar moving average (2026-01-10 through 2026-01-16 = 7 days)
    kpi3_rows = spark.read.parquet(gold_table_path(cfg, "kpi_ca_moyenne_mobile")).orderBy("order_date").collect()
    assert len(kpi3_rows) == 7
    assert kpi3_rows[-1]["ca_cumule_eur"] == 98.0
    assert kpi3_rows[-1]["ca_moy_mobile_7j_eur"] == 14.0  # 98.0 / 7

    # KPI 4: SCD2 price gap
    kpi4_rows = spark.read.parquet(gold_table_path(cfg, "kpi_ecart_prix_scd2")).collect()
    assert sum(r["nb_ecarts_prix"] for r in kpi4_rows) == 1

    # KPI 5: Logs web 404/500 & incident flag
    kpi5_rows = spark.read.parquet(gold_table_path(cfg, "kpi_logs_web_erreurs_jour")).orderBy("event_date").collect()
    assert len(kpi5_rows) == 2
    assert kpi5_rows[0]["alerte_incident"] is False
    assert kpi5_rows[1]["taux_404_pct"] == 50.0
    assert kpi5_rows[1]["taux_500_pct"] == 50.0
    assert kpi5_rows[1]["alerte_incident"] is True

    # KPI 6: Channel/warehouse cancellation & return rates
    kpi6 = {
        (r["channel"], r["warehouse_id"]): r
        for r in spark.read.parquet(gold_table_path(cfg, "kpi_performance_canal_entrepot")).collect()
    }
    assert kpi6[("web", "WH-FR-01")]["taux_annulation_pct"] == 50.0
    assert kpi6[("web", "WH-DE-01")]["taux_retour_pct"] == 100.0


def test_kpi5_raw_apache_regexp_extract(spark):
    raw_df = spark.createDataFrame(
        [
            ('203.0.113.1 - - [07/Jan/2026:14:21:03 +0100] "GET /catalogue/produit/P00042 HTTP/1.1" 200 5123 "-" "Mozilla/5.0" 84',),
            ('203.0.113.2 - - [07/Jan/2026:14:22:03 +0100] "GET /bad HTTP/1.1" 404 0 "-" "Mozilla/5.0" 10',),
            ('203.0.113.3 - - [07/Jan/2026:14:23:03 +0100] "GET /boom HTTP/1.1" 500 0 "-" "Mozilla/5.0" 300',),
        ],
        "raw_line string",
    )
    res = compute_kpi_logs_web_erreurs_jour(raw_df).collect()
    assert len(res) == 1
    assert res[0]["total_requetes"] == 3
    assert res[0]["nb_404"] == 1
    assert res[0]["nb_500"] == 1
    assert res[0]["alerte_incident"] is True


def test_gold_j1_sample_end_to_end(spark, tmp_path):
    cfg = load_config(
        PROJECT_ROOT / "conf" / "app.local.json",
        overrides={
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "gold_dir": str(tmp_path / "gold"),
            "rejects_dir": str(tmp_path / "rejects"),
            "audit_dir": str(tmp_path / "audit_runs"),
        },
    )
    run_bronze(spark, cfg, ingestion_date="2026-01-31")
    run_silver(spark, cfg)
    gold_res = run_gold(spark, cfg, top_n=5)

    assert gold_res["fact_commandes"]["rows_out"] == 98400
    assert gold_res["dim_produits"]["rows_out"] == 579
    assert gold_res["dim_clients"]["rows_out"] == 4677
    assert gold_res["kpi_ca_mensuel_pays"]["rows_out"] > 0
    assert gold_res["kpi_top_produits_pays"]["rows_out"] > 0
    assert gold_res["kpi_ca_moyenne_mobile"]["rows_out"] > 0
    assert gold_res["kpi_ecart_prix_scd2"]["rows_out"] > 0
    assert gold_res["kpi_logs_web_erreurs_jour"]["rows_out"] > 0
    assert gold_res["kpi_performance_canal_entrepot"]["rows_out"] > 0

    # On raw J1 sample, ~1.38% of orders reference unknown/pre-history products; >98% must match SCD2.
    fact_df = spark.read.parquet(gold_table_path(cfg, "fact_commandes"))
    matched = fact_df.filter("catalog_unit_price_eur IS NOT NULL").count()
    assert matched > 97000
    assert fact_df.count() == 98400

    audit_gold = read_audit_runs(spark, cfg).filter("layer = 'gold' AND status = 'SUCCESS'")
    assert audit_gold.count() == len(GOLD_TABLES)
