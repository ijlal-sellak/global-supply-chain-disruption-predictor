from pyspark.sql import SparkSession
from pyspark.ml.classification import LogisticRegression

spark = SparkSession.builder.appName("TrainML_Save").getOrCreate()

print("1. Chargement des données d'entraînement...")
train_df = spark.read.parquet("artifacts/processed/train")

print("2. Entraînement du modèle ML...")
lr = LogisticRegression(featuresCol="features", labelCol="late_delivery_risk")
lr_model = lr.fit(train_df)

print("3. Sauvegarde du modèle...")
lr_model.write().overwrite().save("artifacts/processed/logistic_regression_model")
print(" Modèle ML sauvegardé avec succès dans artifacts/processed/logistic_regression_model")