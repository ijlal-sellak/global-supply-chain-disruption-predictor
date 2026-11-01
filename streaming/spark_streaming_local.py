
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    to_timestamp,
    to_date
)

from schema import EVENT_SCHEMA


# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("SupplyChainLocalStreaming")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 2. Lecture des fichiers JSON en streaming
input_path = os.path.abspath("streaming/input")

events_df = (
    spark.readStream
    .schema(EVENT_SCHEMA)
    .option("maxFilesPerTrigger", 10)
    .json(input_path)
)


# 3. Nettoyage des événements
clean_df = events_df.withColumn(
    "order_time", to_timestamp(col("order_time"))
).withColumn(
    "shipping_time", to_timestamp(col("shipping_time"))
).withColumn(
    "event_time", to_timestamp(col("event_time"))
).withColumn(
    "ingestion_time", to_timestamp(col("ingestion_time"))
).withColumn(
    "event_id", trim(col("event_id"))
).withColumn(
    "order_id", trim(col("order_id"))
)

clean_df = clean_df.filter(
    col("event_id").isNotNull()
    & (col("event_id") != "")
    & col("order_id").isNotNull()
    & (col("order_id") != "")
    & col("event_time").isNotNull()
)

clean_df = clean_df.withColumn(
    "event_date", to_date(col("event_time"))
)


# 4. Écriture des résultats en Parquet
output_path = os.path.abspath("streaming/local_output")
checkpoint_path = os.path.abspath("streaming/local_checkpoint")

query = (
    clean_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", output_path)
    .option("checkpointLocation", checkpoint_path)
    .option("compression", "snappy")
    .partitionBy("event_date")
    .trigger(processingTime="5 seconds")
    .start()
)

print("Streaming local démarré.")
print("Entrée :", input_path)
print("Sortie :", output_path)

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("Arrêt du streaming.")
    query.stop()
finally:
    spark.stop()
