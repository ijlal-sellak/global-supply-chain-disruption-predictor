"""Complete new pipelines fitted only on training orders; no old encoders mixed with new classifiers."""
import argparse
import hashlib
import json
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from ml.evaluate_models import evaluate
from ml.select_best_model import select_best
from integration.common import identifier, write_json

CATEGORICAL = ["shipping_mode", "destination_country", "destination_region", "market"]
NUMERIC = ["scheduled_shipping_days"]
FORBIDDEN = {"actual_shipping_days", "delay_days", "delay_hours", "delivery_status", "shipping_time", "event_time", "late_delivery_risk"}


def feature_stages():
    assert not FORBIDDEN.intersection(CATEGORICAL + NUMERIC)
    return [Imputer(inputCols=NUMERIC, outputCols=["scheduled_shipping_days_imputed"])] + [
        StringIndexer(inputCol=c, outputCol=c+"_idx", handleInvalid="keep") for c in CATEGORICAL] + [
        OneHotEncoder(inputCols=[c+"_idx" for c in CATEGORICAL], outputCols=[c+"_vec" for c in CATEGORICAL], handleInvalid="keep"),
        VectorAssembler(inputCols=["scheduled_shipping_days_imputed"]+[c+"_vec" for c in CATEGORICAL], outputCol="features", handleInvalid="error")]


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--input",default="ingestion/data/processed/events.csv")
    p.add_argument("--output",required=True)
    p.add_argument("--version",required=True)
    p.add_argument("--max-orders",type=int,default=0,help="0 uses all real orders; any bounded subset is explicitly recorded")
    a=p.parse_args(); identifier(a.version)
    out=Path(a.output)
    if out.exists(): raise FileExistsError("Choose a new model output; previous models are preserved")
    out.mkdir(parents=True)
    spark=SparkSession.builder.appName("Week7-Complete-ML-Pipelines").config("spark.sql.shuffle.partitions","2").config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        df=spark.read.option("header",True).option("inferSchema",True).csv(a.input)
        df=df.select(F.col("order_id").cast("string"),*[F.col(c).cast("string") for c in CATEGORICAL],F.col("scheduled_shipping_days").cast("double"),F.col("late_delivery_risk").cast("double"))
        if df.filter(F.col("order_id").isNull() | F.col("late_delivery_risk").isNull() | ~F.col("late_delivery_risk").isin(0.,1.)).count(): raise ValueError("Invalid training identifiers or labels")
        if df.count()!=df.select("order_id").distinct().count(): raise ValueError("Duplicate orders in training source")
        if a.max_orders:
            if a.max_orders<100: raise ValueError("A training subset must have at least 100 orders")
            df=df.orderBy(F.xxhash64("order_id")).limit(a.max_orders)
        bucket=F.pmod(F.xxhash64("order_id",F.lit(42)),F.lit(100))
        train=df.filter(bucket<70).cache(); validation=df.filter((bucket>=70)&(bucket<85)).cache(); test=df.filter(bucket>=85).cache()
        counts={k:d.count() for k,d in [("train",train),("validation",validation),("test",test)]}
        for name,d in [("train",train),("validation",validation),("test",test)]:
            if d.select("late_delivery_risk").distinct().count()!=2: raise ValueError(name+" needs both classes")
        classifiers={"logistic_regression":LogisticRegression(labelCol="late_delivery_risk",maxIter=30,regParam=.01),
            "random_forest":RandomForestClassifier(labelCol="late_delivery_risk",seed=42,numTrees=30,maxDepth=6,maxBins=32),
            "gbt":GBTClassifier(labelCol="late_delivery_risk",seed=42,maxIter=15,maxDepth=4,maxBins=32)}
        comparisons=[]; fitted={}
        for name,classifier in classifiers.items():
            started=time.perf_counter(); model=Pipeline(stages=feature_stages()+[classifier]).fit(train)
            elapsed=time.perf_counter()-started
            path=out/name; model.write().save(str(path))
            restored=PipelineModel.load(str(path))
            before=model.transform(validation).select("order_id","prediction").orderBy("order_id").limit(20).collect()
            after=restored.transform(validation).select("order_id","prediction").orderBy("order_id").limit(20).collect()
            if before!=after: raise AssertionError("Reload changed predictions")
            metrics=dict(model=name,training_seconds=elapsed,**evaluate(restored.transform(validation)))
            comparisons.append(metrics);fitted[name]=restored
            print(json.dumps(dict(stage="validation",**metrics)),flush=True)
        chosen=select_best(comparisons) # validation only; test has not been evaluated
        write_json(out/"selection.json",dict(selected=chosen,criterion="existing ml.select_best_model on validation only"))
        final=[dict(model=name,**evaluate(model.transform(test))) for name,model in fitted.items()]
        fitted[chosen].transform(test).write.parquet(str(out/"test_predictions"))
        source=Path(a.input)
        manifest=dict(version=a.version,spark=spark.version,selected=chosen,model_path=str(out/chosen),
            source=a.input,source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),max_orders=a.max_orders,
            split=counts,features=CATEGORICAL+NUMERIC,forbidden_features=sorted(FORBIDDEN),
            validation=comparisons,test=final,parameters={k:{p.name:v for p,v in c.extractParamMap().items()} for k,c in classifiers.items()},
            protocol="Order hash 70/15/15, seed42; all preprocessing fit only on train; choose on validation; fixed bounded configurations, no hyperparameter search; final test untouched until selection",
            limitations=["Random order-hash split, not chronological", "Prepared DataCo historically fills missing target with zero", "New complete models, not reproductions of historical metrics"])
        write_json(out/"manifest.json",manifest)
        write_json(out/"files.json",[{"path":str(p.relative_to(out)),"sha256":hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(out.rglob("*")) if p.is_file()])
        print(json.dumps(dict(status="passed",selected=chosen,split=counts,output=str(out))),flush=True)
    finally: spark.stop()

if __name__=="__main__":main()
