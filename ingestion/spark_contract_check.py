"""Parse producer JSON with the team's unchanged Spark schema and transformations."""
import json
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from streaming.schema import EVENT_SCHEMA
from streaming.transformations import clean_events


def main():
    spark = (SparkSession.builder.appName('Aya-Week4-Contract-Check')
             .config('spark.hadoop.fs.defaultFS', 'file:///')
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    try:
        source = spark.read.text('ingestion/fixtures/valid_events.jsonl')
        parsed = source.select(F.from_json('value', EVENT_SCHEMA, {'mode': 'FAILFAST'}).alias('data')).select('data.*')
        rows = parsed.orderBy('order_id').collect()
        cleaned = clean_events(parsed).orderBy('order_id').collect()
        assert len(rows) == len(cleaned) == 2
        assert rows[0].event_id == 'dataco-order-900001' and rows[0].actual_shipping_days == 2.0
        assert rows[1].actual_shipping_days is None and rows[1].late_delivery_risk is None
        assert all(row.event_time and row.ingestion_time for row in cleaned)
        assert '_metadata' not in parsed.columns
        result = dict(status='passed', spark=spark.version, rows=len(rows),
                      schema_source='streaming/schema.py::EVENT_SCHEMA (unchanged)',
                      transformations='streaming/transformations.py::clean_events (unchanged)',
                      fixture='synthetic; not a Kafka streaming deployment',
                      nulls_preserved=True, additional_metadata_ignored=True,
                      columns=parsed.columns, schema=parsed.schema.jsonValue())
        Path('docs/evidence/week4_member2/spark_contract.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
        print(json.dumps({k: v for k, v in result.items() if k != 'schema'}))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
