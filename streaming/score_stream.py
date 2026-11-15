import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, udf
from pyspark.sql.types import DoubleType
from pyspark.ml import PipelineModel

# On importe le schéma défini par le Membre 2
from streaming.schema import EVENT_SCHEMA 

def score_and_write(df, batch_id, model, pg_url, pg_props):
    """
    Fonction exécutée pour chaque micro-batch Kafka.
    Attention : le modèle est passé en paramètre, il n'est JAMAIS réentraîné ici.
    """
    if df.count() == 0:
        return

    # 1. Appliquer le modèle ML (transform)
    predictions = model.transform(df)

    # 2. Extraire la probabilité de la classe 1 (risque de retard)
    # Dans Spark ML, la colonne 'probability' est un vecteur [prob_classe_0, prob_classe_1]
    extract_prob = udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
    predictions = predictions.withColumn("risk_score", extract_prob(col("probability")))

    # 3. Sélectionner et renommer les colonnes pour PostgreSQL (Membre 4)
    final_df = predictions.select(
        col("order_id"),
        col("event_time"),
        col("prediction").cast("integer").alias("predicted_late"),
        col("risk_score"),
        col("scored_at")
    )

    # 4. Écriture dans PostgreSQL (Mode Append, le Membre 4 gérera l'UPSERT si besoin)
    print(f"[BATCH {batch_id}] Écriture de {final_df.count()} prédictions dans PostgreSQL...")
    final_df.write \
        .mode("append") \
        .jdbc(url=pg_url, table="prediction_events", properties=pg_props)

def main():
    parser = argparse.ArgumentParser(description="Inférence Spark Streaming")
    parser.add_argument("--model_path", default="artifacts/processed/pipeline_features_model", help="Chemin du modèle")
    parser.add_argument("--checkpoint", default="artifacts/checkpoints/week4", help="Dossier checkpoint")
    args = parser.parse_args()

    # Initialisation de Spark avec le driver PostgreSQL
    spark = SparkSession.builder \
        .appName("SupplyChainStreamingScoring") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 1. Charger le modèle ML UNE SEULE FOIS au démarrage
    print(f"[INFO] Chargement du modèle ML depuis : {args.model_path}")
    model = PipelineModel.load(args.model_path)

    # 2. Lire le flux Kafka (kafka:9092 est le nom DNS Docker défini par M1)
    print("[INFO] Connexion à Kafka...")
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "supply_chain_events") \
        .option("startingOffsets", "latest") \
        .load()

    # 3. Parser le JSON avec le schéma du Membre 2
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*").withColumn("scored_at", current_timestamp())

    # 4. Configuration de la connexion PostgreSQL (Membre 1/Membre 4 fourniront les vrais identifiants)
    pg_url = "jdbc:postgresql://postgres:5432/supply_chain"
    pg_props = {
        "user": "postgres", 
        "password": "password", 
        "driver": "org.postgresql.Driver"
    }

    # 5. Lancer le streaming avec foreachBatch
    print("[INFO] Démarrage du flux Spark Structured Streaming...")
    query = parsed_df.writeStream \
        .foreachBatch(lambda df, epoch_id: score_and_write(df, epoch_id, model, pg_url, pg_props)) \
        .option("checkpointLocation", args.checkpoint) \
        .outputMode("append") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()