"""Read-only audit of prior work, prepared data and Spark field types."""
import argparse
import ast
from collections import Counter
import hashlib
import json
from pathlib import Path

from ingestion.contract import SCHEMA
from ingestion.validate_events import EventValidator, records


def audit(root):
    root = Path(root)
    files = ['ingestion/prepare_data.py', 'ingestion/producer.py', 'ingestion/consumer_check.py',
             'ingestion/contract.py', 'ingestion/schemas/order_event.schema.json',
             'ingestion/requirements.txt', 'ingestion/requirements-dev.txt',
             'tests/test_ingestion_week4.py', 'streaming/schema.py', 'streaming/transformations.py',
             'infra/docker-compose.yml']
    hashes = {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in files}
    tree = ast.parse((root / 'streaming/schema.py').read_text(encoding='utf-8-sig'))
    fields = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'StructField':
            fields[node.args[0].value] = node.args[1].func.id
    mismatches = []
    for name, spark_type in fields.items():
        json_type = SCHEMA['properties'].get(name, {}).get('type')
        json_type = json_type if isinstance(json_type, list) else [json_type]
        expected = {'StringType': 'string', 'DoubleType': 'number', 'IntegerType': 'integer'}[spark_type]
        if expected not in json_type:
            mismatches.append(name)
    mismatches += sorted(set(SCHEMA['required']) - set(fields))
    path = root / 'ingestion/data/processed/events.csv'
    validator = EventValidator()
    accepted = read = 0
    reasons = Counter()
    for _, event, reason in records(path):
        read += 1
        try:
            if reason:
                raise ValueError(reason)
            validator.check(event)
        except ValueError as error:
            reasons[str(error)] += 1
        else:
            accepted += 1
    return dict(source_root=str(root), source_hashes=hashes,
                schema_check='static AST comparison; Spark runtime not executed',
                spark_fields=fields, schema_mismatches=mismatches,
                prepared_data=dict(sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                                   read=read, accepted=accepted, rejected=read-accepted,
                                   reasons=dict(reasons)),
                status='passed' if not mismatches and read == accepted and read > 0 else 'failed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-root', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    result = audit(args.source_root)
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as handle:
        json.dump(result, handle, indent=2)
    print(json.dumps(result))
    return 0 if result['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
