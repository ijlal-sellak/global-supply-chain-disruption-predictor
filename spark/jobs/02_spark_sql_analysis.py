
import argparse
import os

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(
        description="Supply Chain Spark SQL Analysis"
    )

    parser.add_argument(
        "--input",
        default="artifacts/processed/events_cleaned",
        help="Input Parquet directory"
    )

    parser.add_argument(
        "--out",
        default="artifacts/analysis",
        help="Output directory for SQL analysis"
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SupplyChainSQLAnalysis")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n========== LOADING PARQUET DATA ==========")

        df = spark.read.parquet(args.input)

        print(f"Total rows: {df.count()}")
        df.printSchema()

        # Register the Parquet dataset as a SQL table
        df.createOrReplaceTempView("supply_chain_events")

        # SQL analyses
        queries = {

            "01_delivery_risk": """
                SELECT
                    late_delivery_risk,
                    COUNT(*) AS total_orders,
                    ROUND(
                        COUNT(*) * 100.0 /
                        (SELECT COUNT(*) FROM supply_chain_events),
                        2
                    ) AS percentage
                FROM supply_chain_events
                GROUP BY late_delivery_risk
                ORDER BY late_delivery_risk
            """,

            "02_country_analysis": """
                SELECT
                    destination_country,
                    COUNT(*) AS total_orders,
                    SUM(CASE
                        WHEN late_delivery_risk = 1 THEN 1
                        ELSE 0
                    END) AS late_orders,
                    ROUND(AVG(delay_days), 2) AS avg_delay_days,
                    ROUND(
                        SUM(CASE
                            WHEN late_delivery_risk = 1 THEN 1
                            ELSE 0
                        END) * 100.0 / COUNT(*),
                        2
                    ) AS late_rate
                FROM supply_chain_events
                GROUP BY destination_country
                HAVING COUNT(*) >= 30
                ORDER BY late_rate DESC
            """,

            "03_region_analysis": """
                SELECT
                    destination_region,
                    COUNT(*) AS total_orders,
                    SUM(CASE
                        WHEN late_delivery_risk = 1 THEN 1
                        ELSE 0
                    END) AS late_orders,
                    ROUND(AVG(delay_days), 2) AS avg_delay_days,
                    ROUND(
                        SUM(CASE
                            WHEN late_delivery_risk = 1 THEN 1
                            ELSE 0
                        END) * 100.0 / COUNT(*),
                        2
                    ) AS late_rate
                FROM supply_chain_events
                GROUP BY destination_region
                ORDER BY late_rate DESC
            """,

            "04_shipping_mode_analysis": """
                SELECT
                    shipping_mode,
                    COUNT(*) AS total_orders,
                    SUM(CASE
                        WHEN late_delivery_risk = 1 THEN 1
                        ELSE 0
                    END) AS late_orders,
                    ROUND(AVG(delay_days), 2) AS avg_delay_days,
                    ROUND(
                        SUM(CASE
                            WHEN late_delivery_risk = 1 THEN 1
                            ELSE 0
                        END) * 100.0 / COUNT(*),
                        2
                    ) AS late_rate
                FROM supply_chain_events
                GROUP BY shipping_mode
                ORDER BY late_rate DESC
            """,

            "05_delivery_status_analysis": """
                SELECT
                    delivery_status,
                    COUNT(*) AS total_orders,
                    ROUND(
                        COUNT(*) * 100.0 /
                        (SELECT COUNT(*) FROM supply_chain_events),
                        2
                    ) AS percentage
                FROM supply_chain_events
                GROUP BY delivery_status
                ORDER BY total_orders DESC
            """,

            "06_monthly_analysis": """
                SELECT
                    DATE_FORMAT(order_time, 'yyyy-MM') AS order_month,
                    COUNT(*) AS total_orders,
                    SUM(CASE
                        WHEN late_delivery_risk = 1 THEN 1
                        ELSE 0
                    END) AS late_orders,
                    ROUND(AVG(delay_days), 2) AS avg_delay_days
                FROM supply_chain_events
                GROUP BY DATE_FORMAT(order_time, 'yyyy-MM')
                ORDER BY order_month
            """
        }

        print("\n========== SPARK SQL ANALYSIS ==========")

        for name, query in queries.items():

            print(f"\n========== {name.upper()} ==========")

            result = spark.sql(query)

            result.show(30, truncate=False)

            output_path = os.path.join(args.out, name)

            (
                result.coalesce(1)
                .write
                .mode("overwrite")
                .option("header", True)
                .csv(output_path)
            )

            print(f"Results exported to: {output_path}")

        print("\n========== ALL SQL ANALYSES COMPLETED ==========")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
