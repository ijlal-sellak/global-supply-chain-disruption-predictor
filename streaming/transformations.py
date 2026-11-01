
from pyspark.sql.functions import (
    col,
    trim,
    to_timestamp,
    to_date
)


def clean_events(df):
    """
    Nettoie et transforme les événements reçus depuis Kafka.
    """

    # Convertir les colonnes de dates en Timestamp
    df = df.withColumn(
        "order_time",
        to_timestamp(col("order_time"))
    )

    df = df.withColumn(
        "shipping_time",
        to_timestamp(col("shipping_time"))
    )

    df = df.withColumn(
        "event_time",
        to_timestamp(col("event_time"))
    )

    df = df.withColumn(
        "ingestion_time",
        to_timestamp(col("ingestion_time"))
    )

    # Supprimer les espaces inutiles dans les identifiants
    df = df.withColumn(
        "event_id",
        trim(col("event_id"))
    )

    df = df.withColumn(
        "order_id",
        trim(col("order_id"))
    )

    # Garder uniquement les événements valides
    df = df.filter(
        col("event_id").isNotNull()
        & (col("event_id") != "")
        & col("order_id").isNotNull()
        & (col("order_id") != "")
        & col("event_time").isNotNull()
    )

    # Ajouter une colonne pour faciliter le partitionnement par date
    df = df.withColumn(
        "event_date",
        to_date(col("event_time"))
    )

    return df
