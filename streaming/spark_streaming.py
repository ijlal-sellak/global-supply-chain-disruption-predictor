
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from schema import EVENT_SCHEMA
from transformations import clean_events


# ==========================================
# 1. CONFIGURATION
# ==========================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

KAFKA_TOPIC = "supply_chain_events"

HDFS_OUTPUT_PATH = (
    "hdfs://namenode:9000/supply-chain/events"
)

CHECKPOINT_PATH = (
    "hdfs://namenode:9000/checkpoints/supply-chain-streaming"
)


# ==========================================
# 2. CREATION DE LA SESSION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("GlobalSupplyChainStreaming")
    .master("spark://spark-master:7077")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    )
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 3. LECTURE DES DONNEES DEPUIS KAFKA
# ==========================================

print("Connexion à Kafka...")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", "1000")
    .load()
)


# ==========================================
# 4. CONVERSION DU JSON
# ==========================================

print("Lecture des événements JSON...")

json_df = kafka_df.select(
    from_json(
        col("value").cast("string"),
        EVENT_SCHEMA
    ).alias("data")
)

events_df = json_df.select("data.*")


# ==========================================
# 5. NETTOYAGE ET TRANSFORMATION
# ==========================================

print("Nettoyage des événements...")

clean_df = clean_events(events_df)


# ==========================================
# 6. ENREGISTREMENT DANS HDFS
# ==========================================

print("Démarrage du streaming vers HDFS...")

query = (
    clean_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", HDFS_OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("compression", "snappy")
    .partitionBy("event_date")
    .trigger(processingTime="5 seconds")
    .start()
)


# ==========================================
# 7. MAINTIEN DU STREAMING
# ==========================================

print("Streaming démarré.")
print("Topic Kafka :", KAFKA_TOPIC)
print("Destination HDFS :", HDFS_OUTPUT_PATH)

try:
    query.awaitTermination()

except KeyboardInterrupt:
    print("Arrêt du streaming demandé.")
    query.stop()

finally:
    spark.stop()
