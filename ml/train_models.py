"""Run with python -m ml.train_models from the repository root."""
import argparse
import csv
import hashlib
import json
import logging
import platform
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from ml.config import LABEL, SEED, estimators, session
from ml.data_validation import validate, validate_pair
from ml.evaluate_models import evaluate, curves
from ml.predict import load_model, predict
from ml.select_best_model import select_best
from ml.audit_preprocessing import audit

LOG = logging.getLogger(__name__)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False), encoding='utf-8')


def audit_pipeline(spark, path):
    metadata = []
    for file in sorted(Path(path).rglob('part-*.txt')):
        metadata.append(json.loads(file.read_text(encoding='utf-8')))
    missing = [str(d.relative_to(path)) for d in sorted((Path(path) / 'stages').iterdir())
               if 'VectorAssembler' not in d.name and not (d / 'data').exists()]
    try:
        pipeline = PipelineModel.load(str(path))
        return dict(loadable=True, stages=len(pipeline.stages), metadata=metadata, missing_data=missing)
    except Exception as exc:
        LOG.warning('Original preprocessing pipeline cannot be loaded: %s', str(exc)[:250])
        return dict(loadable=False, error=str(exc)[:1500], missing_data=missing, metadata=metadata,
                    action='Obtain complete original fitted pipeline from its author; do not refit or reorder categories.')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--train', default='artifacts/processed/train')
    parser.add_argument('--test', default='artifacts/processed/test')
    parser.add_argument('--pipeline', default='artifacts/processed/pipeline_features_model')
    parser.add_argument('--results', default='ml/results')
    parser.add_argument('--models', default='ml/models')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    out, models = Path(args.results), Path(args.models)
    # No overwrites: a new experiment requires new output directories.
    if models.exists() and any(models.iterdir()):
        raise FileExistsError(f'{models} already contains artifacts; choose a new --models directory')
    if (out / 'model_comparison.json').exists():
        raise FileExistsError(f'{out} already contains results; choose a new --results directory')
    out.mkdir(parents=True, exist_ok=True)
    models.mkdir(parents=True, exist_ok=True)
    spark = session()
    try:
        assert spark.range(10).count() == 10
        write_json(out / 'spark_smoke.json', dict(status='passed', spark=spark.version, python=platform.python_version(),
                   java=spark.sparkContext._jvm.java.lang.System.getProperty('java.version')))
        train, test = spark.read.parquet(args.train).cache(), spark.read.parquet(args.test).cache()
        stats = validate_pair(train, test)
        write_json(out / 'data_validation.json', stats)
        write_json(out / 'input_schema.json', train.schema.jsonValue())
        LOG.info('Validated train=%s test=%s dimensions=%s', stats['train']['rows'], stats['test']['rows'], stats['train']['dimensions'])
        pipeline_audit = audit_pipeline(spark, args.pipeline)
        write_json(out / 'pipeline_audit.json', pipeline_audit)
        write_json(out / 'preprocessing_integrity.json', audit(args.pipeline))
        # Hash by identifier keeps all rows of an order in one partition and is independent of row order.
        bucket = F.pmod(F.xxhash64(F.col('order_id').cast('string'), F.lit(SEED)), F.lit(5))
        fit, validation = train.filter(bucket != 0).cache(), train.filter(bucket == 0).cache()
        selection_stats = dict(fit=validate(fit, 'selection_fit'), validation=validate(validation, 'validation'))
        validation_results, params = [], {}
        for name, estimator in estimators().items():
            params[name] = {p.name: v for p, v in estimator.extractParamMap().items()}
            LOG.info('Training validation candidate %s', name)
            start = time.perf_counter()
            candidate = estimator.fit(fit)
            elapsed = time.perf_counter() - start
            predictions = candidate.transform(validation).cache()
            validation_results.append(dict(model=name, training_seconds=elapsed, **evaluate(predictions)))
            predictions.unpersist()
        selected = select_best(validation_results)
        write_json(out / 'validation_comparison.json', validation_results)
        write_json(out / 'selected_model.json', dict(model=selected, selection_dataset='train-only order-hash validation',
            criterion='Max positive-class F1; ties: recall, PR-AUC, model name; require TN>0 and precision>prevalence',
            preprocessing_caveat='Existing preprocessing fitted on all original train, including validation; final test stays held out.'))
        LOG.info('Selected %s before test evaluation', selected)
        fit.unpersist()
        validation.unpersist()
        results, curve_data, importance = [], {}, {}
        reload_checks = {}
        for name, estimator in estimators().items():
            LOG.info('Training final %s on full designated train', name)
            start = time.perf_counter()
            model = estimator.fit(train)
            elapsed = time.perf_counter() - start
            model.write().save(str(models / name))
            predictions = model.transform(test).cache()
            results.append(dict(model=name, training_seconds=elapsed, **evaluate(predictions)))
            curve_data[name] = curves(predictions)
            if hasattr(model, 'featureImportances'):
                importance[name] = [dict(index=i, name=n, importance=float(model.featureImportances[i]))
                                    for i, n in enumerate(stats['feature_names'])]
            sample = test.orderBy('order_id').limit(20).cache()
            before = predict(model, sample).orderBy('order_id').collect()
            restored = load_model(name, models / name)
            after = predict(restored, sample).orderBy('order_id').collect()
            if before != after or len(after) != 20:
                raise AssertionError(f'{name}: save/reload changed predictions')
            reload_checks[name] = dict(status='passed', rows=len(after), identical_predictions=True,
                                       schema=predict(restored, sample).schema.jsonValue())
            sample.unpersist()
            predictions.unpersist()
        write_json(out / 'model_comparison.json', results)
        with (out / 'model_comparison.csv').open('w', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)
        write_json(out / 'curves.json', curve_data)
        write_json(out / 'feature_importance.json', importance)
        write_json(out / 'reload_checks.json', reload_checks)
        sources = {}
        for directory in (args.train, args.test, args.pipeline):
            for file in sorted(Path(directory).rglob('*')):
                if file.is_file() and not file.name.startswith('.'):
                    sources[str(file)] = hashlib.sha256(file.read_bytes()).hexdigest()
        try:
            commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
        except (OSError, subprocess.CalledProcessError):
            commit = 'unavailable in runtime; see execution evidence'
        write_json(out / 'experiment_metadata.json', dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),
            git_base=commit, spark=spark.version, python=platform.python_version(),
            platform=platform.system(), filesystem=spark.sparkContext._jsc.hadoopConfiguration().get('fs.file.impl'),
            java=spark.sparkContext._jvm.java.lang.System.getProperty('java.version'), seed=SEED,
            paths=vars(args), parameters=params, data=stats, selection_data=selection_stats,
            source_sha256=sources, pipeline_loadable=pipeline_audit['loadable'],
            protocol='Fixed baselines; select on train-only hash partition, refit all on full train, evaluate test once. Threshold=0.5; exact Spark AUC numBins=0.',
            prediction_time='Order creation; planned service level and destination available; no observed delivery outcomes.',
            limitations=['Random order-group split, not chronological.', 'Preprocessing frozen from full original train during model selection.',
                        'Original upstream preprocessing model incomplete; raw-event inference blocked.',
                        'Upstream producer fills missing target with zero; raw-source missingness not recoverable here.']))
        LOG.info('Completed: %s', json.dumps(results))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
