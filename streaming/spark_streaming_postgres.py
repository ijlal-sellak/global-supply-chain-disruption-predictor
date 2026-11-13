
import os
import uuid

import psycopg2
from psycopg2 import sql

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

from schema import EVENT_SCHEMA
from transformations import clean_events


# ==========================================
# 1. CONFIGURATION
# ==========================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)
KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "supply_chain_events"
)

DB_HOST = os.getenv("POSTGRES_HOST", "postgres")
DB_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("POSTGRES_DB", "supply_chain_db")
DB_USER = os.environ["POSTGRES_USER"]
DB_PASSWORD = os.environ["POSTGRES_PASSWORD"]

JDBC_URL = (
    f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

JDBC_PROPERTIES = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "driver": "org.postgresql.Driver"
}

FINAL_TABLE = "public.dataco_streaming_test"

CHECKPOINT_PATH = os.getenv(
    "POSTGRES_STREAMING_CHECKPOINT",
    "hdfs://namenode:9000/checkpoints/"
    "supply-chain-postgres-v1"
)

# Colonnes de la table PostgreSQL existante
EVENT_COLUMNS = [
    field.name for field in EVENT_SCHEMA.fields
]


# ==========================================
# 2. CREATION DE LA SESSION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("GlobalSupplyChainPostgresStreaming")
    .master("local[1]")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 3. FONCTION D'ECRITURE IDEMPOTENTE
# ==========================================

def save_batch(batch_df, batch_id):

    print(
        f"Debut du batch {batch_id}",
        flush=True
    )

    # Conversion JSON -> colonnes Spark
    parsed_events = (
        batch_df
        .select(
            from_json(
                col("value").cast("string"),
                EVENT_SCHEMA
            ).alias("event")
        )
        .select("event.*")
    )

    # Reutiliser les transformations de l'equipe
    cleaned_events = clean_events(parsed_events)

    # Retirer event_date (absent de PostgreSQL)
    # et supprimer les doublons du batch
    events = (
        cleaned_events
        .drop("event_date")
        .dropDuplicates(["event_id"])
        .select(*EVENT_COLUMNS)
    )

    if events.isEmpty():
        print(
            f"Batch {batch_id}: aucun evenement valide",
            flush=True
        )
        return

    # Table de staging unique par tentative
    staging_name = (
        f"dataco_stage_{batch_id}_"
        f"{uuid.uuid4().hex[:12]}"
    )

    staging_table = f"public.{staging_name}"

    # Ecriture Spark -> PostgreSQL
    # Les colonnes Timestamp sont converties
    # en texte pour la table de staging existante.
    timestamp_columns = [
        "order_time",
        "shipping_time",
        "event_time",
        "ingestion_time"
    ]

    for column_name in timestamp_columns:
        events = events.withColumn(
            column_name,
            col(column_name).cast("string")
        )

    events.write.jdbc(
        url=JDBC_URL,
        table=staging_table,
        mode="error",
        properties=JDBC_PROPERTIES
    )

    # Transaction PostgreSQL :
    # insertion idempotente + suppression staging
    connection = None

    try:
        connection = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )

        with connection:
            with connection.cursor() as cursor:

                cursor.execute(
                    "SELECT pg_advisory_xact_lock(%s)",
                    (874210,)
                )

                # Colonnes explicites pour eviter
                # les erreurs d'ordre des colonnes
                column_identifiers = sql.SQL(", ").join(
                    sql.Identifier(name)
                    for name in EVENT_COLUMNS
                )

                cursor.execute(
                    sql.SQL("""
                        INSERT INTO {}
                        ({})
                        SELECT {}
                        FROM {}
                        ON CONFLICT (event_id)
                        DO NOTHING
                    """).format(
                        sql.Identifier(
                            "public",
                            "dataco_streaming_test"
                        ),
                        column_identifiers,
                        column_identifiers,
                        sql.Identifier(
                            "public",
                            staging_name
                        )
                    )
                )

                inserted = cursor.rowcount

                # Nettoyage du staging
                cursor.execute(
                    sql.SQL("DROP TABLE {}").format(
                        sql.Identifier(
                            "public",
                            staging_name
                        )
                    )
                )

        print(
            f"Batch {batch_id}: "
            f"{inserted} nouveaux evenements inseres",
            flush=True
        )

    finally:
        if connection is not None:
            connection.close()


# ==========================================
# 4. LECTURE DEPUIS KAFKA
# ==========================================

try:
    print(
        "Connexion au topic Kafka :",
        KAFKA_TOPIC,
        flush=True
    )

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
    )

    # ======================================
    # 5. DEMARRAGE DU STREAMING
    # ======================================

    query = (
        kafka_df.writeStream
        .foreachBatch(save_batch)
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()

    print(
        "Pipeline Kafka -> Spark -> PostgreSQL termine !",
        flush=True
    )

finally:
    spark.stop()
