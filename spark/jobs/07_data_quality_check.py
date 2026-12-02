from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegressionModel

def main():
    spark = SparkSession.builder.appName("Quality_Check_S6").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Chargement d'un échantillon de données
    df = spark.read.parquet("artifacts/processed/events_cleaned").limit(100)

    print("\n=== 1. CONTRÔLES QUALITÉ ===")
    total = df.count()
    null_ids = df.filter(col("order_id").isNull()).count()
    duplicates = total - df.dropDuplicates(["order_id"]).count()
    
    print(f"Total lignes analysées : {total}")
    print(f"Complétude (order_id manquants) : {null_ids}")
    print(f"Unicité (doublons d'order_id) : {duplicates}")

    # 2. Test Cohérence Batch vs Streaming
    print("\n=== 2. COMPARAISON BATCH VS STREAMING (sur 5 lignes) ===")
    # On simule un mini-lot
    mini_batch = df.limit(5)
    
    # Chargement des modèles
    feature_model = PipelineModel.load("artifacts/processed/pipeline_features_model")
    ml_model = LogisticRegressionModel.load("artifacts/processed/logistic_regression_model")

    # Prédiction Batch
    features_batch = feature_model.transform(mini_batch)
    predictions_batch = ml_model.transform(features_batch)
    
    print("Résultats des prédictions (Batch) :")
    predictions_batch.select("order_id", "prediction", "probability").show(truncate=False)
    
    print("💡 Vérifie que ces scores correspondent exactement à ceux générés par ton flux Streaming (score_stream.py).")
    
    spark.stop()

if __name__ == "__main__":
    main()
    
    