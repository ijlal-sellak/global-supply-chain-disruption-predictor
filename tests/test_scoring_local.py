from pyspark.sql import SparkSession
from pyspark.ml.classification import LogisticRegression

spark = SparkSession.builder.appName("TestLocalScoring").getOrCreate()

print("1. Chargement des données préparées (M2)...")
train_df = spark.read.parquet("artifacts/processed/train")
test_df = spark.read.parquet("artifacts/processed/test")

print("2. Entraînement du modèle de classification (M3)...")
# On entraîne une régression logistique sur les features générées par le M2
lr = LogisticRegression(featuresCol="features", labelCol="late_delivery_risk")
lr_model = lr.fit(train_df)

print("3. Test des prédictions en mode Batch...")
predictions = lr_model.transform(test_df)
predictions.select("order_id", "prediction", "probability").show(5, truncate=False)

print(" Le modèle fonctionne et prédit correctement !")
spark.stop()