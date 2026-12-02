import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def run_profile(spark, is_optimized):
    print(f"\n{'='*40}")
    print(f" LANCEMENT DU TEST : {'OPTIMISÉ' if is_optimized else 'BASELINE (AVANT)'}")
    print(f"{'='*40}")

    # 1. Lecture des données (chemin local ou HDFS)
    df = spark.read.parquet("artifacts/processed/events_cleaned")

    # 2. Mesure du nombre de partitions
    print(f"Nombre de partitions initiales : {df.rdd.getNumPartitions()}")

    if is_optimized:
        # OPTIMISATION 1 : Ajustement des partitions de shuffle
        spark.conf.set("spark.sql.shuffle.partitions", "8")
        # OPTIMISATION 2 : Filtrer tôt les colonnes utiles (éviter le SELECT *)
        df = df.select("order_id", "shipping_mode", "destination_country", "scheduled_shipping_days", "late_delivery_risk")
        # OPTIMISATION 3 : Filtrer les valeurs nulles avant les traitements lourds
        df = df.filter(col("order_id").isNotNull())

    start_time = time.time()

    # 3. Exécution d'une transformation lourde (ex: group by)
    result = df.groupBy("destination_country").count().orderBy("count", ascending=False)
    
    # Affichage du plan d'exécution Spark (demandé par le PDF)
    print("\n--- PLAN D'EXÉCUTION SPARK (EXPLAIN) ---")
    result.explain("formatted")

    # Action qui déclenche le calcul
    result.show(5)

    end_time = time.time()
    duration = end_time - start_time
    print(f"⏱️ TEMPS D'EXÉCUTION : {duration:.2f} secondes\n")

def main():
    spark = SparkSession.builder.appName("Spark_Optimization_S6").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Test 1 : Sans optimisation (Baseline)
    run_profile(spark, is_optimized=False)

    # Test 2 : Avec optimisation
    run_profile(spark, is_optimized=True)

    spark.stop()

if __name__ == "__main__":
    main()