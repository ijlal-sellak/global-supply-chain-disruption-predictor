"""Focused contract tests; genuine save/reload tests use a small Spark classifier."""
import pytest
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.linalg import Vectors
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F
from ml.config import LABEL, estimators, session
from ml.data_validation import validate, validate_pair
from ml.evaluate_models import binary_metrics, evaluate
from ml.predict import load_model, predict
from ml.select_best_model import select_best


@pytest.fixture(scope='module')
def spark():
    runtime = session()
    yield runtime
    runtime.stop()


@pytest.fixture
def data(spark):
    # SQL fixtures exercise the same JVM-only path as the prepared Parquet inputs.
    # They do not require unrelated Python worker processes on Windows.
    return spark.range(12).select(F.col('id').alias('order_id'),
        (F.col('id') % 2).cast('double').alias(LABEL),
        array_to_vector(F.array((F.col('id') % 2).cast('double'), F.col('id').cast('double'))).alias('features'))


def test_valid_schema(data):
    result = validate(data)
    assert result['rows'] == 12 and result['dimensions'] == 2
    assert result['classes'] == {'0': 6, '1': 6}


def test_missing_features(data):
    with pytest.raises(ValueError, match='missing columns'):
        validate(data.drop('features'))


def test_wrong_feature_type(data):
    with pytest.raises(ValueError, match='VectorUDT'):
        validate(data.withColumn('features', F.lit('not a vector')))


def test_mismatched_schema(data):
    different = data.withColumn('order_id', F.col('order_id').cast('string'))
    with pytest.raises(ValueError, match='schemas'):
        validate_pair(data, different)


def test_empty(data):
    with pytest.raises(ValueError, match='empty'):
        validate(data.limit(0))


@pytest.mark.parametrize('label', [2.0, -1.0, float('nan'), None])
def test_invalid_labels(spark, data, label):
    bad = data.limit(1).withColumn('order_id', F.lit(99).cast('long')).withColumn(LABEL, F.lit(label).cast('double'))
    with pytest.raises(ValueError, match='invalid binary labels'):
        validate(data.union(bad))


def test_missing_class(data):
    with pytest.raises(ValueError, match='both target classes'):
        validate(data.filter(f'{LABEL} = 0'))


@pytest.mark.parametrize('vector', [None, Vectors.dense([float('nan'), 1]), Vectors.dense([float('inf'), 0]), Vectors.dense([1])])
def test_bad_vectors(spark, data, vector):
    value = (F.when(F.lit(False), F.col('features')) if vector is None else
             array_to_vector(F.array(*[F.lit(float(x)) for x in vector])))
    bad = data.limit(1).withColumn('features', value)
    with pytest.raises(ValueError):
        validate(data.union(bad))


def test_order_overlap(data):
    with pytest.raises(ValueError, match='contamination'):
        validate_pair(data, data)


def test_metrics():
    m = binary_metrics(30, 10, 5, 55)
    assert m['accuracy'] == .85
    assert m['precision_late'] == pytest.approx(55 / 65)
    assert m['recall_late'] == pytest.approx(55 / 60)
    assert m['f1_late'] == pytest.approx(110 / 125)
    assert m['weighted_f1'] == pytest.approx((60 * 110 / 125 + 40 * 60 / 75) / 100)
    assert binary_metrics(10, 0, 3, 0)['precision_late'] == 0
    with pytest.raises(ValueError):
        binary_metrics(0, 0, 0, 0)
    with pytest.raises(ValueError):
        binary_metrics(-1, 1, 1, 1)


def test_configuration(spark):
    def params():
        return {name: {p.name: v for p, v in model.extractParamMap().items()}
                for name, model in estimators().items()}
    assert params() == params()
    assert params()['random_forest']['seed'] == 42


def test_selection():
    all_late = dict(model='all_late', **binary_metrics(0, 40, 0, 60), pr_auc=.6)
    good = dict(model='good', **binary_metrics(30, 10, 5, 55), pr_auc=.9)
    assert select_best([all_late, good]) == 'good'
    with pytest.raises(ValueError):
        select_best([all_late])


def test_save_reload_and_prediction(data, tmp_path):
    model = LogisticRegression(labelCol=LABEL, maxIter=5).fit(data)
    path = str(tmp_path / 'lr')
    model.save(path)
    loaded = load_model('logistic_regression', path)
    before, after = predict(model, data), predict(loaded, data)
    assert before.orderBy('order_id').collect() == after.orderBy('order_id').collect()
    assert after.columns == ['order_id', 'prediction', 'probability_late']
    assert all(0 <= r.probability_late <= 1 for r in after.collect())
    metrics = evaluate(loaded.transform(data))
    assert 0 <= metrics['roc_auc'] <= 1


def test_invalid_predictions(spark):
    df = spark.range(1).select(F.lit(1.).alias(LABEL), F.lit(2.).alias('prediction'))
    with pytest.raises(ValueError, match='binary'):
        evaluate(df)
