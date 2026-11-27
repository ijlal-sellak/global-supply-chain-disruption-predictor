"""Validate the versioned Member 3 schema without changing streaming code."""
import argparse
import ast
import hashlib
import importlib.util
import json
from pathlib import Path
from ingestion.contract import SCHEMA, validate_event

REFERENCE = Path(__file__).resolve().parents[1] / 'tests/fixtures/week6/member3_schema.py'


def inspect_schema(path=REFERENCE):
    source = Path(path).read_text(encoding='utf-8')
    fields = {}
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'StructField':
            name = ast.literal_eval(node.args[0])
            dtype = node.args[1].func.id
            nullable = ast.literal_eval(node.args[2])
            fields[name] = dict(type=dtype, nullable=nullable)
    expected = {k: v for k, v in SCHEMA['properties'].items() if k != '_metadata'}
    if set(fields) != set(expected):
        raise ValueError('Spark/JSON field mismatch')
    types = {'string': 'StringType', 'number': 'DoubleType', 'integer': 'IntegerType'}
    for name, prop in expected.items():
        json_type = prop['type']
        json_type = next(t for t in json_type if t != 'null') if isinstance(json_type, list) else json_type
        if fields[name]['type'] != types[json_type]:
            raise ValueError('Spark/JSON type mismatch: ' + name)
        if isinstance(prop['type'], list) and 'null' in prop['type'] and not fields[name]['nullable']:
            raise ValueError('Spark cannot accept nullable field: ' + name)
    return dict(status='passed', mode='static_contract', fields=fields,
                source_commit='699a2e693a98cc65bd81cafdecc4bdebe6a228b4',
                source_path='streaming/schema.py', reference_sha256=hashlib.sha256(source.encode()).hexdigest(),
                limitation='Spark schema permits nulls even for producer-required identifiers; producer validation remains stricter')


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def runtime(source, schema_path=REFERENCE):
    from pyspark.sql import SparkSession, functions as F
    from ingestion.validate_events import records
    schema = load(schema_path, 'member3_schema').EVENT_SCHEMA
    clean_events = load(Path(schema_path).with_name('member3_transformations.py'), 'member3_transformations').clean_events
    payloads = []
    for _, event, reason in records(source):
        if reason:
            raise ValueError(reason)
        payloads.append(validate_event(event))
        if len(payloads) == 100:
            break
    spark = (SparkSession.builder.master('local[2]').appName('Member2-Week6-Contract')
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    try:
        parsed = spark.createDataFrame([(p,) for p in payloads], ['value']).select(
            F.from_json('value', schema, {'mode': 'FAILFAST'}).alias('data')).select('data.*')
        rows = clean_events(parsed).collect()
        expected = {json.loads(p)['event_id'] for p in payloads}
        assert {r.event_id for r in rows} == expected
        assert len(rows) == len(payloads)
        assert all(r.event_time is not None and r.ingestion_time is not None for r in rows)
        return dict(status='passed', mode='pyspark_local_runtime', spark_version=spark.version,
                    rows=len(rows), columns=parsed.columns,
                    limitation='Local from_json + Member3 clean_events; not the complete Kafka/HDFS streaming deployment')
    finally:
        spark.stop()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default='ingestion/fixtures/week5/valid_100.jsonl')
    p.add_argument('--runtime', action='store_true')
    p.add_argument('--output', required=True)
    args = p.parse_args()
    result = inspect_schema()
    if args.runtime:
        result['runtime'] = runtime(args.input)
    Path(args.output).write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
