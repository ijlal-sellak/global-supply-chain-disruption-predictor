"""Fixed baselines and runtime configuration; no test-set tuning."""
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.sql import SparkSession
import pyspark

LABEL = "late_delivery_risk"
SEED = 42


def session():
    spark = (SparkSession.builder.appName("AyaSdour-Week3-ML")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.eventLog.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if pyspark.__version__ != spark.version:
        spark.stop()
        raise RuntimeError(f'PySpark {pyspark.__version__} must match JVM Spark {spark.version}')
    return spark


def estimators():
    common = dict(featuresCol="features", labelCol=LABEL)
    return {
        "logistic_regression": LogisticRegression(**common, maxIter=100, regParam=0.01, elasticNetParam=0.0, tol=1e-6),
        "random_forest": RandomForestClassifier(**common, seed=SEED, numTrees=80, maxDepth=6, maxBins=32),
        "gbt": GBTClassifier(**common, seed=SEED, maxIter=40, maxDepth=4, maxBins=32, stepSize=0.1),
    }
