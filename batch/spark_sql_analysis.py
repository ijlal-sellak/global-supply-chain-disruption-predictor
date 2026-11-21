"""
Module Batch - Spark SQL & KPI
Responsable : Membre 4
Objectif : Calculer les 5 KPI officiels sur les données Parquet.
"""

import argparse
from pyspark.sql import SparkSession

DEFAULT_INPUT = "hdfs://namenode:9000/data/supply_chain/silver"
OUTPUT_DIR = "batch/output"

def parse_args():
    parser = argparse.ArgumentParser(description="Spark SQL KPI analysis")
    parser.add_argument("--input", default=DEFAULT_INPUT, help="Chemin du Parquet")
    parser.add_argument("--output", default=OUTPUT_DIR, help="Dossier de sortie")
    return parser.parse_args()

def build_spark():
    return (
        SparkSession.builder
        .appName("SupplyChainKPI")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

def main():
    args = parse_args()
    spark = build_spark()
    print(f"[INFO] Lecture du Parquet : {args.input}")

    try:
        df = spark.read.parquet(args.input)
        df.createOrReplaceTempView("events")

       
        # KPI 1 : Nombre d'expéditions (total_orders)
       
        print("\n=== KPI 1 : Nombre d'expéditions ===")
        kpi1 = spark.sql("""
            SELECT COUNT(DISTINCT order_id) AS total_orders FROM events
        """)
        kpi1.show(truncate=False)
        kpi1.write.mode("overwrite").option("header", True).csv(f"{args.output}/kpi_1_total_orders")

       
        # KPI 2 : Retard moyen (avg_delay_hours)
        
        print("\n=== KPI 2 : Retard moyen ===")
        kpi2 = spark.sql("""
            SELECT ROUND(AVG(delay_hours), 2) AS avg_delay_hours FROM events
        """)
        kpi2.show(truncate=False)
        kpi2.write.mode("overwrite").option("header", True).csv(f"{args.output}/kpi_2_avg_delay")

       
        # KPI 3 : Taux de retard (basé sur delay_hours > 0)
       
        print("\n=== KPI 3 : Taux de retard global ===")
        kpi3 = spark.sql("""
            SELECT 
                ROUND(SUM(CASE WHEN delay_hours > 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS late_rate_pct 
            FROM events
        """)
        kpi3.show(truncate=False)
        kpi3.write.mode("overwrite").option("header", True).csv(f"{args.output}/kpi_3_late_rate")

        
        # KPI 4 : Perturbations / Retards par pays de destination
       
        print("\n=== KPI 4 : Par pays de destination ===")
        kpi4 = spark.sql("""
            SELECT 
                destination_country,
                COUNT(*) AS total_events,
                COUNT(DISTINCT order_id) AS total_orders,
                ROUND(AVG(delay_hours), 2) AS avg_delay_hours,
                ROUND(SUM(CASE WHEN delay_hours > 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS late_rate_pct
            FROM events
            WHERE destination_country IS NOT NULL
            GROUP BY destination_country
            ORDER BY avg_delay_hours DESC
        """)
        kpi4.show(truncate=False)
        kpi4.write.mode("overwrite").option("header", True).csv(f"{args.output}/kpi_4_by_country")

       
        # KPI 5 : Perturbations par type (Shipping Mode)
       
        print("\n=== KPI 5 : Par type de transport ===")
        kpi5 = spark.sql("""
            SELECT 
                shipping_mode,
                COUNT(*) AS total_events,
                ROUND(AVG(delay_hours), 2) AS avg_delay_hours
            FROM events
            WHERE shipping_mode IS NOT NULL
            GROUP BY shipping_mode
            ORDER BY total_events DESC
        """)
        kpi5.show(truncate=False)
        kpi5.write.mode("overwrite").option("header", True).csv(f"{args.output}/kpi_5_by_mode")

        print(f"\n[SUCCES] Les 5 KPI sont exportés dans {args.output}/")

    except Exception as e:
        print(f"\n[ERREUR] Impossible de lire ou traiter les données : {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()