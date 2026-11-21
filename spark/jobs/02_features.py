import argparse
import os
from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, Imputer
from pyspark.ml import Pipeline

def main():
    parser = argparse.ArgumentParser(description="Feature Engineering S3")
    parser.add_argument("--input", default="ingestion/data/processed/events.csv", help="Chemin du fichier source")
    parser.add_argument("--out", default="artifacts/processed", help="Dossier de sortie")
    args = parser.parse_args()

    # Configuration de Spark
    spark = SparkSession.builder.appName("FeatureEngineering_Equipe2").getOrCreate()

    print(f"[INFO] Lecture des données depuis {args.input}...")
    
    # Détection du format (CSV ou Parquet)
    if args.input.endswith(".csv"):
        df = spark.read.csv(args.input, header=True, inferSchema=True)
    else:
        df = spark.read.parquet(args.input)

    # 1. Définition des colonnes
    label_col = "late_delivery_risk"
    
    # On vérifie que le label existe
    if label_col not in df.columns:
        print(f"[ERREUR] La colonne cible '{label_col}' n'existe pas dans le jeu de données.")
        spark.stop()
        return

    # Colonnes à exclure (Fuite de données et ID)
    leakage_and_ids = ["order_id", "delay_hours", "delay_days", "delivery_status", "actual_shipping_days"]
    
    # Liste des features (on filtre pour ne garder que celles qui existent vraiment)
    potential_cat = ["shipping_mode", "destination_country", "destination_region", "market"]
    potential_num = ["scheduled_shipping_days", "order_item_quantity"]
    
    cat_cols = [c for c in potential_cat if c in df.columns]
    num_cols = [c for c in potential_num if c in df.columns]

    print(f"[INFO] Colonnes catégorielles trouvées : {cat_cols}")
    print(f"[INFO] Colonnes numériques trouvées : {num_cols}")

    # 2. Split Train / Test sans fuite (sur les order_id uniques)
    print("[INFO] Séparation Train/Test (anti-fuite)...")
    if "order_id" in df.columns:
        # On récupère les IDs uniques
        unique_orders = df.select("order_id").distinct()
        # On split les IDs
        train_ids, test_ids = unique_orders.randomSplit([0.8, 0.2], seed=42)
        # On rejoint avec le dataframe principal
        train_df = df.join(train_ids, on="order_id", how="inner")
        test_df = df.join(test_ids, on="order_id", how="inner")
    else:
        # Fallback si pas d'order_id
        train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

    # 3. Construction du Pipeline Spark ML
    stages = []

    # A. Traitement des numériques (Imputer pour les valeurs nulles)
    if num_cols:
        imputed_cols = [f"{c}_imputed" for c in num_cols]
        imputer = Imputer(inputCols=num_cols, outputCols=imputed_cols, strategy="mean")
        stages.append(imputer)
    else:
        imputed_cols = []

    # B. Traitement des catégorielles (StringIndexer + OneHotEncoder)
    if cat_cols:
        indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in cat_cols]
        encoders = [OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_vec") for c in cat_cols]
        stages.extend(indexers)
        stages.extend(encoders)
        encoded_cols = [f"{c}_vec" for c in cat_cols]
    else:
        encoded_cols = []

    # C. Assemblage final
    assembler_inputs = imputed_cols + encoded_cols
    if not assembler_inputs:
        print("[ERREUR] Aucune feature trouvée pour l'assemblage.")
        spark.stop()
        return

    assembler = VectorAssembler(inputCols=assembler_inputs, outputCol="features", handleInvalid="keep")
    stages.append(assembler)

    pipeline = Pipeline(stages=stages)

    # 4. Entraînement du pipeline et transformation
    print("[INFO] Ajustement du pipeline sur le Train...")
    pipeline_model = pipeline.fit(train_df)

    train_prepared = pipeline_model.transform(train_df)
    test_prepared = pipeline_model.transform(test_df)

    # 5. Sauvegarde
    print(f"[INFO] Sauvegarde des données préparées dans {args.out}...")
    os.makedirs(args.out, exist_ok=True)
    
    train_prepared.write.mode("overwrite").parquet(f"{args.out}/train")
    test_prepared.write.mode("overwrite").parquet(f"{args.out}/test")
    
    model_path = f"{args.out}/pipeline_features_model"
    pipeline_model.write().overwrite().save(model_path)

    print(f" Succès ! Train : {train_prepared.count()} lignes | Test : {test_prepared.count()} lignes.")
    print(f" Modèle de pipeline sauvegardé dans : {model_path}")
    spark.stop()

if __name__ == "__main__":
    main()