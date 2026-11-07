"""Load a Spark classifier and expose a compact streaming-compatible output."""
import argparse
import json
from pathlib import Path
from pyspark.ml.classification import LogisticRegressionModel, RandomForestClassificationModel, GBTClassificationModel
from pyspark.ml.functions import vector_to_array
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import functions as F
from ml.config import session

LOADERS = {'logistic_regression': LogisticRegressionModel, 'random_forest': RandomForestClassificationModel,
           'gbt': GBTClassificationModel}


def load_model(name, path):
    return LOADERS[name].load(str(path))


def predict(model, data):
    if 'features' not in data.columns or not isinstance(data.schema['features'].dataType, VectorUDT):
        raise ValueError('Inference requires the original Spark features vector')
    # This API is valid for batch DataFrames and within streaming foreachBatch.
    identifiers = [c for c in ('order_id', 'event_id', 'event_time') if c in data.columns]
    return model.transform(data).select(*identifiers, F.col('prediction').cast('int').alias('prediction'),
                                        vector_to_array('probability')[1].alias('probability_late'))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--results', default='ml/results')
    parser.add_argument('--models', default='ml/models')
    parser.add_argument('--input', default='artifacts/processed/test')
    args = parser.parse_args()
    selected = json.loads((Path(args.results) / 'selected_model.json').read_text())['model']
    spark = session()
    try:
        model = load_model(selected, Path(args.models) / selected)
        output = predict(model, spark.read.parquet(args.input).limit(20))
        rows = output.collect()
        if not rows or any(r.prediction not in (0, 1) or not 0 <= r.probability_late <= 1 for r in rows):
            raise ValueError('Inference smoke test failed')
        result = dict(model=selected, rows=len(rows), schema=output.schema.jsonValue(), status='passed')
        (Path(args.results) / 'inference_smoke.json').write_text(json.dumps(result, indent=2))
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
