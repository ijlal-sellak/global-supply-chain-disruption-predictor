
import argparse
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.evaluation import BinaryClassificationEvaluator


def main():
    parser = argparse.ArgumentParser(
        description="Evaluation des predictions du modele Spark ML"
    )

    parser.add_argument("--predictions", required=True)
    parser.add_argument("--out", default="metrics")
    parser.add_argument("--label-col", default="label")
    parser.add_argument("--prediction-col", default="prediction")
    parser.add_argument("--probability-col", default="probability")

    parser.add_argument("--model-name", default="Non precise")
    args = parser.parse_args()
    if os.path.exists(args.out):
        raise FileExistsError("Choose a new evaluation output; preserve previous results")

    spark = (
        SparkSession.builder
        .appName("SupplyChainModelEvaluation")
        .getOrCreate()
    )

    df = spark.read.parquet(args.predictions)

    required = [args.label_col, args.prediction_col]
    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(
            f"Colonnes absentes : {missing}. "
            f"Colonnes disponibles : {df.columns}"
        )

    data = df.select(
        F.col(args.label_col).cast("double").alias("label"),
        F.col(args.prediction_col).cast("double").alias("prediction"),
        *(
            [F.col(args.probability_col).alias("probability")]
            if args.probability_col in df.columns else []
        )
    ).dropna(subset=["label", "prediction"])

    invalid = data.filter(
        (~F.col("label").isin(0.0, 1.0)) |
        (~F.col("prediction").isin(0.0, 1.0))
    ).count()

    if invalid:
        raise ValueError(f"{invalid} lignes ont des classes invalides.")

    counts = data.agg(
        F.sum(
            F.when((F.col("label") == 1) &
                   (F.col("prediction") == 1), 1).otherwise(0)
        ).alias("TP"),
        F.sum(
            F.when((F.col("label") == 0) &
                   (F.col("prediction") == 0), 1).otherwise(0)
        ).alias("TN"),
        F.sum(
            F.when((F.col("label") == 0) &
                   (F.col("prediction") == 1), 1).otherwise(0)
        ).alias("FP"),
        F.sum(
            F.when((F.col("label") == 1) &
                   (F.col("prediction") == 0), 1).otherwise(0)
        ).alias("FN")
    ).first()

    tp = int(counts["TP"] or 0)
    tn = int(counts["TN"] or 0)
    fp = int(counts["FP"] or 0)
    fn = int(counts["FN"] or 0)

    total = tp + tn + fp + fn

    if not total:
        raise ValueError("Cannot evaluate empty predictions")

    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0.0
    )
    accuracy = (tp + tn) / total if total else 0.0

    results = {
        "model": args.model_name,
        "positive_class": 1,
        "total": total,
        "TP": tp,
        "TN": tn,
        "FP": fp,
        "FN": fn,
        "accuracy": accuracy,
        "precision_late": precision,
        "recall_late": recall,
        "f1_late": f1
    }

    if "probability" in data.columns:
        try:
            evaluator_roc = BinaryClassificationEvaluator(
                labelCol="label",
                rawPredictionCol="probability",
                metricName="areaUnderROC", numBins=0
            )
            evaluator_pr = BinaryClassificationEvaluator(
                labelCol="label",
                rawPredictionCol="probability",
                metricName="areaUnderPR", numBins=0
            )
            results["roc_auc"] = evaluator_roc.evaluate(data)
            results["pr_auc"] = evaluator_pr.evaluate(data)
        except Exception as exc:
            results["auc_note"] = str(exc)

    os.makedirs(args.out, exist_ok=True)

    with open(
        os.path.join(args.out, "evaluation_metrics.json"),
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(results, file, indent=4, ensure_ascii=False)

    confusion = spark.createDataFrame(
        [
            ("Actual 0 - No delay", tn, fp),
            ("Actual 1 - Delay", fn, tp)
        ],
        ["Actual / Predicted", "Predicted 0", "Predicted 1"]
    )

    confusion.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(os.path.join(args.out, "confusion_matrix"))

    print("\n===== EVALUATION RESULTS =====")
    for key, value in results.items():
        print(f"{key}: {value}")

    print("\n===== CONFUSION MATRIX =====")
    confusion.show(truncate=False)

    print(f"Results saved in: {args.out}")

    spark.stop()


if __name__ == "__main__":
    main()
