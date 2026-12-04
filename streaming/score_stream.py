import argparse
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, udf, lit, to_timestamp
from pyspark.sql.types import DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegressionModel
from streaming.schema import EVENT_SCHEMA

def process_batch(df, batch_id, feature_model, ml_model, pg_url, pg_props, hdfs_silver, hdfs_bronze, quarantine_path):
    total_count = df.count()
    if total_count == 0:
        return

    start_time = time.time() # Tâche 20 : Mesurer le délai

    # Tâche 16 : Sauvegarde des données brutes dans le dossier "Bronze"
    df.write.mode("append").parquet(f"{hdfs_bronze}/batch_{batch_id}")

    # Tâche 15 : Quarantaine (Données mal formées / valeurs manquantes)
    valid_df = df.filter(col("order_id").isNotNull() & col("event_id").isNotNull())
    invalid_df = df.filter(col("order_id").isNull() | col("event_id").isNull())
    invalid_count = invalid_df.count()
    valid_count = valid_df.count()

    # Tâche 20 : Contrôle des volumes
    print(f"\n[BATCH {batch_id}] 📥 Reçus: {total_count} | ✅ Valides: {valid_count} | ⚠️ Invalides: {invalid_count}")

    if invalid_count > 0:
        invalid_df.write.mode("append").parquet(f"{quarantine_path}/batch_{batch_id}")

    if valid_count > 0:
        # Tâche 16 : Sauvegarde des données nettoyées dans le dossier "Silver"
        valid_df.write.mode("append").parquet(f"{hdfs_silver}/batch_{batch_id}")
        
        # Tâche 18 : Transformations ML
        features_df = feature_model.transform(valid_df)
        predictions = ml_model.transform(features_df)

        # Tâche 19 : Extraction des champs demandés
        extract_prob = udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
        predictions = predictions.withColumn("risk_score", extract_prob(col("probability")))

        final_df = predictions.select(
            col("event_id"),
            col("order_id"),
            col("prediction").cast("integer").alias("predicted_late"),
            col("risk_score"),
            current_timestamp().alias("predicted_at"),
            lit("v1.0").alias("model_version")
        )

        # Écriture PostgreSQL
        final_df.write.mode("append").jdbc(url=pg_url, table="prediction_events", properties=pg_props)
        
        # Tâche 20 : Mesure du temps
        end_time = time.time()
        print(f"[BATCH {batch_id}] 💾 {valid_count} prédictions écrites en base. (Temps: {end_time - start_time:.2f}s)")

def main():
    # Tâche 16 : Chemins configurables
    parser = argparse.ArgumentParser()
    parser.add_argument("--checkpoint", default="artifacts/checkpoints/week5", help="Dossier checkpoint")
    parser.add_argument("--hdfs-silver", default="artifacts/hdfs_simulation/silver", help="Chemin données nettoyées")
    parser.add_argument("--hdfs-bronze", default="artifacts/hdfs_simulation/bronze", help="Chemin données brutes")
    parser.add_argument("--quarantine", default="artifacts/hdfs_simulation/quarantine", help="Chemin quarantaine")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("Week5_SparkML_Pipeline") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # Création des dossiers
    for path in [args.hdfs_silver, args.hdfs_bronze, args.quarantine]:
        os.makedirs(path, exist_ok=True)

    # Tâche 18 : Chargement des modèles
    print("[INFO] Chargement des modèles ML...")
    feature_model = PipelineModel.load("artifacts/processed/pipeline_features_model")
    ml_model = LogisticRegressionModel.load("artifacts/processed/logistic_regression_model")

    # Tâche 14 : Lecture Kafka (Topic de test)
    print("[INFO] Connexion à Kafka (topic: supply_chain_week5_test)...")
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "supply_chain_week5_test") \
        .option("startingOffsets", "latest") \
        .load()

    # Tâche 15 : Parsing et Dédoublonnage
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data")
    ).select("data.*") \
     .withColumn("event_ts", to_timestamp(col("event_time"))) \
     .withWatermark("event_ts", "10 minutes") \
     .dropDuplicates(["event_id"])

    pg_url = "jdbc:postgresql://postgres:5432/supply_chain"
    pg_props = {"user": "postgres", "password": "password", "driver": "org.postgresql.Driver"}

    print("[INFO] Démarrage du streaming...")
    query = parsed_df.writeStream \
        .foreachBatch(lambda df, epoch_id: process_batch(df, epoch_id, feature_model, ml_model, pg_url, pg_props, args.hdfs_silver, args.hdfs_bronze, args.quarantine)) \
        .option("checkpointLocation", args.checkpoint) \
        .outputMode("append") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()