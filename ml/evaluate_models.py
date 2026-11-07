"""Binary metrics and exact grouped-score curves from Spark predictions."""
from pyspark.sql import functions as F, Window
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from ml.config import LABEL


def binary_metrics(tn, fp, fn, tp):
    if any(x < 0 or int(x) != x for x in (tn, fp, fn, tp)):
        raise ValueError('Confusion counts must be nonnegative integers')
    n = tn + fp + fn + tp
    if not n:
        raise ValueError('Cannot evaluate empty predictions')
    div = lambda a, b: a / b if b else 0.0
    precision, recall = div(tp, tp + fp), div(tp, tp + fn)
    f1 = div(2 * tp, 2 * tp + fp + fn)
    f0 = div(2 * tn, 2 * tn + fp + fn)
    return dict(accuracy=(tp + tn) / n, precision_late=precision, recall_late=recall,
                f1_late=f1, weighted_f1=((tp + fn) * f1 + (tn + fp) * f0) / n,
                tn=tn, fp=fp, fn=fn, tp=tp)


def evaluate(predictions):
    counts = {}
    for r in predictions.groupBy(LABEL, 'prediction').count().collect():
        if r[LABEL] not in (0, 1) or r.prediction not in (0, 1):
            raise ValueError('Labels and predictions must be binary and non-null')
        counts[(int(r[LABEL]), int(r.prediction))] = r['count']
    result = binary_metrics(*(counts.get(k, 0) for k in ((0, 0), (0, 1), (1, 0), (1, 1))))
    if not (result['tp'] + result['fn']) or not (result['tn'] + result['fp']):
        raise ValueError('AUC requires both classes')
    for metric, name in [('areaUnderROC', 'roc_auc'), ('areaUnderPR', 'pr_auc')]:
        result[name] = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol='rawPrediction',
                                                     metricName=metric, numBins=0).evaluate(predictions)
    return result


def curves(predictions):
    scores = predictions.select(vector_to_array('probability')[1].alias('score'), F.col(LABEL).alias('label'))
    grouped = scores.groupBy('score').agg(F.sum('label').alias('pos'), F.count('*').alias('n'))
    window = Window.orderBy(F.desc('score')).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    rows = grouped.select('score', F.sum('pos').over(window).alias('tp'),
                          F.sum(F.col('n') - F.col('pos')).over(window).alias('fp')).orderBy(F.desc('score')).collect()
    positives, negatives = rows[-1].tp, rows[-1].fp
    return [dict(threshold=float(r.score), recall=r.tp / positives, fpr=r.fp / negatives,
                 precision=r.tp / (r.tp + r.fp)) for r in rows]


def main():
    import argparse
    import json
    from pathlib import Path
    from ml.config import session
    from ml.predict import LOADERS, load_model
    parser = argparse.ArgumentParser(description='Re-evaluate saved models without fitting or selecting again')
    parser.add_argument('--models', default='ml/models')
    parser.add_argument('--input', default='artifacts/processed/test')
    parser.add_argument('--output', default='ml/results/reevaluation.json')
    args = parser.parse_args()
    spark = session()
    try:
        data = spark.read.parquet(args.input).cache()
        results = []
        for name in LOADERS:
            predictions = load_model(name, Path(args.models) / name).transform(data).cache()
            results.append(dict(model=name, **evaluate(predictions)))
            predictions.unpersist()
        Path(args.output).write_text(json.dumps(results, indent=2), encoding='utf-8')
        print(json.dumps(results, indent=2))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
