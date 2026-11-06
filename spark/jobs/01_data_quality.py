

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    StringType,
    DoubleType
)


def main():

    # =========================================================
    # 1. ARGUMENTS
    # =========================================================

    parser = argparse.ArgumentParser(
        description="Supply Chain Data Quality Pipeline"
    )

    parser.add_argument("--input", required=True)
    parser.add_argument("--out", required=True)

    args = parser.parse_args()

    # =========================================================
    # 2. SPARK INITIALIZATION
    # =========================================================

    spark = (
        SparkSession.builder
        .appName("SupplyChainDataQuality")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n========== SPARK INFORMATION ==========")
        print("Spark version:", spark.version)
        print("Spark master:", spark.sparkContext.master)

        # =====================================================
        # 3. EXPLICIT SCHEMA DEFINITION
        # =====================================================

        schema = StructType([
            StructField("order_id", LongType(), True),
            StructField("order_time", StringType(), True),
            StructField("shipping_time", StringType(), True),
            StructField("actual_shipping_days", IntegerType(), True),
            StructField("scheduled_shipping_days", IntegerType(), True),
            StructField("late_delivery_risk", IntegerType(), True),
            StructField("delivery_status", StringType(), True),
            StructField("shipping_mode", StringType(), True),
            StructField("destination_country", StringType(), True),
            StructField("destination_region", StringType(), True),
            StructField("market", StringType(), True),
            StructField("event_id", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("delay_days", DoubleType(), True),
            StructField("delay_hours", DoubleType(), True)
        ])

        # =====================================================
        # 4. CSV LOADING
        # =====================================================

        print("\n========== LOADING DATA ==========")

        df = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .schema(schema)
            .csv(args.input)
        )

        initial_count = df.count()

        print("Total rows:", initial_count)
        print("Total columns:", len(df.columns))

        # =====================================================
        # 5. DATE CONVERSION
        # =====================================================

        df = (
            df
            .withColumn("order_time", F.to_timestamp("order_time"))
            .withColumn("shipping_time", F.to_timestamp("shipping_time"))
            .withColumn("event_time", F.to_timestamp("event_time"))
        )

        print("\n========== DATA SCHEMA ==========")
        df.printSchema()

        print("\n========== FIRST 5 ROWS ==========")
        df.show(5, truncate=False)

        # =====================================================
        # 6. ORDER ID CARDINALITY
        # =====================================================

        print("\n========== ORDER ID CARDINALITY ==========")

        distinct_orders = df.select("order_id").distinct().count()

        null_order_ids = df.filter(
            F.col("order_id").isNull()
        ).count()

        print("Distinct order_id:", distinct_orders)
        print("Null order_id:", null_order_ids)

        # =====================================================
        # 7. NULL VALUES
        # =====================================================

        print("\n========== NULL VALUES ==========")

        null_counts = df.select([
            F.count(
                F.when(F.col(c).isNull(), 1)
            ).alias(c)
            for c in df.columns
        ])

        null_counts.show(truncate=False)

        # =====================================================
        # 8. DUPLICATE CHECK
        # =====================================================

        print("\n========== DUPLICATE CHECK ==========")

        duplicate_count = (
            df.groupBy("order_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        print("Duplicated order IDs:", duplicate_count)

        # =====================================================
        # 9. TARGET DISTRIBUTION
        # =====================================================

        print("\n========== TARGET DISTRIBUTION ==========")

        df.groupBy("late_delivery_risk") \
            .count() \
            .orderBy("late_delivery_risk") \
            .show()

        print("\n========== DELIVERY STATUS DISTRIBUTION ==========")

        df.groupBy("delivery_status") \
            .count() \
            .orderBy(F.desc("count")) \
            .show(truncate=False)

        # =====================================================
        # 10. DELAY STATISTICS
        # =====================================================

        print("\n========== DELAY STATISTICS ==========")

        df.select(
            F.min("delay_days").alias("min_delay_days"),
            F.max("delay_days").alias("max_delay_days"),
            F.avg("delay_days").alias("avg_delay_days"),
            F.min("delay_hours").alias("min_delay_hours"),
            F.max("delay_hours").alias("max_delay_hours"),
            F.avg("delay_hours").alias("avg_delay_hours")
        ).show()

        # =====================================================
        # 11. DELAY CONSISTENCY
        # =====================================================

        print("\n========== DELAY CONSISTENCY ==========")

        inconsistent_delays = df.filter(
            (
                F.abs(
                    F.col("delay_days") -
                    (
                        F.col("actual_shipping_days") -
                        F.col("scheduled_shipping_days")
                    )
                ) > 0.001
            )
            |
            (
                F.abs(
                    F.col("delay_hours") -
                    F.col("delay_days") * 24
                ) > 0.001
            )
        )

        print(
            "Inconsistent delay records:",
            inconsistent_delays.count()
        )

        # =====================================================
        # 12. TIMESTAMP VALIDATION
        # =====================================================

        print("\n========== TIMESTAMP CHECK ==========")

        invalid_timestamps = df.filter(
            F.col("shipping_time") < F.col("order_time")
        )

        print(
            "Shipping before order:",
            invalid_timestamps.count()
        )

        print(
            "Null timestamps:",
            df.filter(
                F.col("order_time").isNull()
                | F.col("shipping_time").isNull()
                | F.col("event_time").isNull()
            ).count()
        )

        # =====================================================
        # 13. NEGATIVE DELAYS
        # =====================================================

        print("\n========== NEGATIVE DELAYS ==========")

        negative_delays = df.filter(
            F.col("delay_days") < 0
        )

        print(
            "Orders delivered earlier than scheduled:",
            negative_delays.count()
        )

        # Negative delays are not automatically errors.
        # They indicate early deliveries.

        # =====================================================
        # 14. VALUE RANGE CHECKS
        # =====================================================

        print("\n========== VALUE RANGE CHECKS ==========")

        invalid_risk = df.filter(
            ~F.col("late_delivery_risk").isin(0, 1)
            | F.col("late_delivery_risk").isNull()
        )

        invalid_shipping_days = df.filter(
            (F.col("actual_shipping_days") < 0)
            | (F.col("scheduled_shipping_days") < 0)
        )

        print("Invalid risk values:", invalid_risk.count())
        print("Invalid shipping day values:", invalid_shipping_days.count())

        # =====================================================
        # 15. CLEANING
        # =====================================================

        print("\n========== DATA CLEANING ==========")

        # Remove rows without a valid order identifier.
        # Remove duplicate order IDs, keeping one occurrence.
        # Negative delays are not automatically removed.

        cleaned_df = (
            df
            .filter(F.col("order_id").isNotNull())
            .dropDuplicates(["order_id"])
        )

        cleaned_count = cleaned_df.count()

        print("Rows before cleaning:", initial_count)
        print("Rows after cleaning:", cleaned_count)
        print("Rows removed:", initial_count - cleaned_count)

        # =====================================================
        # 16. PARQUET EXPORT
        # =====================================================

        print("\n========== PARQUET EXPORT ==========")

        output_path = os.path.join(args.out, "events_cleaned")

        (
            cleaned_df
            .coalesce(1)
            .write
            .mode("overwrite")
            .parquet(output_path)
        )

        print("Parquet successfully exported to:", output_path)

        # Verify that the exported Parquet can be read.
        parquet_df = spark.read.parquet(output_path)

        print("Parquet rows:", parquet_df.count())

        print("\n========== PIPELINE COMPLETED ==========")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
