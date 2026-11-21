from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

spark = SparkSession.builder.appName("KafkaCompatibilityTest").getOrCreate()

# 1. On simule un événement JSON venant de Kafka
json_data = """
{"order_id": "TEST-001", "shipping_mode": "Standard Class", "destination_country": "France", "destination_region": "Western Europe", "market": "Europe", "scheduled_shipping_days": 4.0, "order_item_quantity": 2}
"""
df_mock = spark.read.json(spark.sparkContext.parallelize([json_data]))

print("[INFO] Données d'entrée (simulées depuis Kafka) :")
df_mock.show(truncate=False)

# 2. On charge ton PipelineModel sauvegardé
model_path = "artifacts/processed/pipeline_features_model"
print(f"[INFO] Chargement du PipelineModel depuis {model_path}...")
pipeline_model = PipelineModel.load(model_path)

# 3. On applique le pipeline sur les données mock
print("[INFO] Transformation des données...")
df_transformed = pipeline_model.transform(df_mock)

# 4. On vérifie que la colonne 'features' a bien été créée
print("[INFO] Résultat (la colonne 'features' contient le vecteur prêt pour le ML) :")
df_transformed.select("order_id", "features").show(truncate=False)

print(" Test de compatibilité Kafka réussi !")
spark.stop()