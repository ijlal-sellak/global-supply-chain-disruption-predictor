"""Fail-fast validation of the existing, immutable prepared datasets."""
import hashlib
from pyspark.ml.linalg import VectorUDT
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from ml.config import LABEL


def validate(df, name="dataset", require_both=True):
    missing = {LABEL, "features"} - set(df.columns)
    if missing:
        raise ValueError(f"{name}: missing columns {sorted(missing)}")
    if not isinstance(df.schema["features"].dataType, VectorUDT):
        raise ValueError(f"{name}: features must be Spark VectorUDT")
    if not isinstance(df.schema[LABEL].dataType, NumericType):
        raise ValueError(f"{name}: label must be numeric")
    counts = {r[LABEL]: r['count'] for r in df.groupBy(LABEL).count().collect()}
    if not counts:
        raise ValueError(f"{name}: empty dataset")
    if any(k not in (0, 1) for k in counts):
        raise ValueError(f"{name}: invalid binary labels: {counts}")
    if require_both and set(counts) != {0, 1}:
        raise ValueError(f"{name}: both target classes required")
    if df.filter(F.col("features").isNull()).limit(1).count():
        raise ValueError(f"{name}: null feature vector")
    arr = vector_to_array("features")
    if df.filter(F.exists(arr, lambda x: F.isnan(x) | (F.abs(x) == float('inf')))).limit(1).count():
        raise ValueError(f"{name}: non-finite feature value")
    dimensions = [r[0] for r in df.select(F.size(arr)).distinct().collect()]
    if len(dimensions) != 1 or dimensions[0] <= 0:
        raise ValueError(f"{name}: inconsistent or empty feature dimensions: {dimensions}")
    metadata_size = df.schema['features'].metadata.get('ml_attr', {}).get('num_attrs')
    if metadata_size is not None and dimensions[0] != metadata_size:
        raise ValueError(f"{name}: feature metadata dimension mismatch")
    nulls = df.select([F.sum(F.col(c).isNull().cast('long')).alias(c) for c in df.columns]).first().asDict()
    return dict(rows=sum(counts.values()), classes={str(int(k)): v for k, v in counts.items()},
                dimensions=dimensions[0], null_counts=nulls,
                schema_sha256=hashlib.sha256(df.schema.json().encode()).hexdigest(),
                distinct_orders=df.select('order_id').distinct().count() if 'order_id' in df.columns else None)


def validate_pair(train, test):
    stats = {'train': validate(train, 'train'), 'test': validate(test, 'test')}
    if train.schema != test.schema:
        raise ValueError('Train/test schemas or feature metadata differ')
    if stats['train']['dimensions'] != stats['test']['dimensions']:
        raise ValueError('Train/test feature dimensions differ')
    if 'order_id' not in train.columns:
        raise ValueError('order_id required to verify split isolation')
    if any(stats[s]['null_counts']['order_id'] for s in ('train', 'test')):
        raise ValueError('Null order identifiers prevent split verification')
    stats['shared_orders'] = train.select('order_id').distinct().join(test.select('order_id').distinct(), 'order_id').count()
    if stats['shared_orders']:
        raise ValueError('Train/test order contamination detected')
    attrs = train.schema['features'].metadata.get('ml_attr', {}).get('attrs', {})
    names = {a['idx']: a['name'] for group in attrs.values() for a in group}
    allowed = ('scheduled_shipping_days_imputed', 'shipping_mode_vec_', 'destination_country_vec_',
               'destination_region_vec_', 'market_vec_')
    if len(names) != stats['train']['dimensions'] or any(not n.startswith(allowed) for n in names.values()):
        raise ValueError('Feature provenance absent or outside audited order-time allowlist')
    stats['feature_names'] = [names[i] for i in range(len(names))]
    inputs = ['scheduled_shipping_days_imputed', 'shipping_mode_vec', 'destination_country_vec',
              'destination_region_vec', 'market_vec']
    for name, frame in [('train', train), ('test', test)]:
        rebuilt = VectorAssembler(inputCols=inputs, outputCol='_audit_features').transform(frame)
        if rebuilt.filter(vector_to_array('features') != vector_to_array('_audit_features')).limit(1).count():
            raise ValueError(f'{name}: feature values disagree with declared assembler inputs')
        if frame.filter(F.col('scheduled_shipping_days').isNotNull() &
                        (F.col('scheduled_shipping_days') != F.col('scheduled_shipping_days_imputed'))).limit(1).count():
            raise ValueError(f'{name}: planned duration differs from encoded numerical feature')
    stats['assembler_value_parity'] = True
    return stats
