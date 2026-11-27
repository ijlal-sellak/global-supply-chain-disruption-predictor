
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType
)

# Structure des messages JSON envoyés par Kafka
EVENT_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_time", StringType(), True),
    StructField("shipping_time", StringType(), True),

    StructField("actual_shipping_days", DoubleType(), True),
    StructField("scheduled_shipping_days", DoubleType(), True),

    StructField("late_delivery_risk", IntegerType(), True),

    StructField("delivery_status", StringType(), True),
    StructField("shipping_mode", StringType(), True),

    StructField("destination_country", StringType(), True),
    StructField("destination_region", StringType(), True),
    StructField("market", StringType(), True),

    StructField("event_id", StringType(), True),
    StructField("event_time", StringType(), True),

    StructField("delay_days", DoubleType(), True),
    StructField("delay_hours", DoubleType(), True),

    StructField("ingestion_time", StringType(), True)
])
