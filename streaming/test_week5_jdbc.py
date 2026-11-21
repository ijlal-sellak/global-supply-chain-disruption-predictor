
import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Week5-JDBC-Validation")
    .getOrCreate()
)

host = os.environ.get("POSTGRES_HOST", "postgres")
port = os.environ.get("POSTGRES_PORT", "5432")
database = os.environ["POSTGRES_DB"]
user = os.environ["POSTGRES_USER"]
password = os.environ["POSTGRES_PASSWORD"]

jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"

print("=== WEEK 5 - SPARK JDBC TEST ===")

df = (
    spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "public.infra_week5_test")
    .option("user", user)
    .option("password", password)
    .option("driver", "org.postgresql.Driver")
    .load()
)

df.show(truncate=False)

print("Nombre de lignes :", df.count())
print("JDBC SPARK -> POSTGRESQL : PASS")

spark.stop()
