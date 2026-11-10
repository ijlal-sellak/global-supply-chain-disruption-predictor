"""Opt-in real Kafka integration suite; uses ONLY the dedicated Compose project."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

from ingestion.contract import prepare_event
from ingestion.consumer_check import consume

COMPOSE = ['docker', 'compose', '-f', 'ingestion/docker-compose.kafka-test.yml']


def write(path, value):
    Path(path).write_text(json.dumps(value, indent=2), encoding='utf-8')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default='ingestion/data/processed/events.csv')
    p.add_argument('--output', default='docs/evidence/week4_member2')
    args = p.parse_args()
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    from confluent_kafka.admin import AdminClient, NewTopic
    import confluent_kafka
    import importlib.metadata
    broker = '127.0.0.1:19092'
    admin = AdminClient({'bootstrap.servers': broker})
    prefix = 'aya_w4_' + uuid.uuid4().hex[:10]
    checks = {}
    commands = []

    def topic(suffix):
        name = prefix + '_' + suffix
        admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(30)
        return name

    def producer(name, suffix, rate=0, count=100, extra=(), broker_address=broker):
        cmd = [sys.executable, '-m', 'ingestion.producer', '--input', args.input,
               '--broker', broker_address, '--topic', name, '--rate', str(rate),
               '--max-events', str(count), '--stats', str(out / (suffix + '.json')),
               '--rejects', str(out / (suffix + '_rejects.jsonl')), *extra]
        commands.append(cmd)
        return cmd

    def execute(cmd, name, expected=0):
        with (out / (name + '.jsonl')).open('w', encoding='utf-8') as log, (out / (name + '_stderr.txt')).open('w', encoding='utf-8') as errors:
            result = subprocess.run(cmd, stdout=log, stderr=errors, timeout=120)
        if result.returncode != expected:
            raise RuntimeError(f'{name}: exit {result.returncode}, expected {expected}')
        return json.loads((out / (name + '.json')).read_text())

    rows = list(csv.DictReader(Path(args.input).open(encoding='utf-8-sig', newline='')))
    checks['dataset'] = dict(rows=len(rows), distinct_orders=len({r['order_id'] for r in rows}),
                             columns=list(rows[0]), sha256=hashlib.sha256(Path(args.input).read_bytes()).hexdigest(),
                             labels={value: sum(r['late_delivery_risk'] == value for r in rows) for value in ('0', '1', '')})
    write(out / 'dataset_audit.json', checks['dataset'])
    checks['dry_run'] = execute(producer('unused', 'dry_run', extra=['--dry-run']), 'dry_run')
    assert checks['dry_run']['validated'] == 100 and checks['dry_run']['confirmed'] == 0
    performance = []
    for rate in (10, 50, 100):
        name = topic('rate' + str(rate))
        suffix = 'rate_' + str(rate)
        result = execute(producer(name, suffix, rate), suffix)
        consumed = consume(broker, name, 100, 30)
        assert result['confirmed'] == 100 and result['pending'] == 0 and result['delivery_errors'] == 0
        assert consumed['consumed'] == 100 and consumed['unique_ids'] == 100
        assert consumed['watermarks']['0'] == {'low': 0, 'high': 100}
        assert consumed['offsets']['0'] == {'first': 0, 'last': 99, 'count': 100}
        write(out / (suffix + '_consumer.json'), consumed)
        performance.append(result)
    write(out / 'performance.json', performance)
    checks['performance'] = 'passed; see performance.json and per-rate consumer proofs'

    # Real unreachable endpoint: client must report failure within the delivery deadline.
    failed = execute(producer('unavailable', 'unavailable', count=2, broker_address='127.0.0.1:19093',
                              extra=['--delivery-timeout', '3']), 'unavailable', expected=1)
    assert failed['confirmed'] == 0 and failed['delivery_errors'] == 2
    checks['unavailable'] = failed

    # Start producer while the isolated broker is stopped, then restore that same broker.
    name = topic('recovery')
    subprocess.run([*COMPOSE, 'stop', 'kafka'], check=True, timeout=60)
    try:
        with (out / 'recovery.jsonl').open('w', encoding='utf-8') as log, (out / 'recovery_stderr.txt').open('w', encoding='utf-8') as errors:
            process = subprocess.Popen(producer(name, 'recovery', count=10, extra=['--delivery-timeout', '60']),
                                       stdout=log, stderr=errors)
            time.sleep(3)
            subprocess.run([*COMPOSE, 'start', 'kafka'], check=True, timeout=60)
            code = process.wait(timeout=90)
        assert code == 0
    finally:
        subprocess.run([*COMPOSE, 'start', 'kafka'], check=True, timeout=60)
    recovered = json.loads((out / 'recovery.json').read_text())
    assert recovered['confirmed'] == 10
    recovered_consumer = consume(broker, name, 10, 30)
    assert recovered_consumer['consumed'] == 10
    write(out / 'recovery_consumer.json', recovered_consumer)
    checks['recovery'] = recovered

    # Portable graceful-stop mechanism exercises the same stop predicate as signals.
    name = topic('interrupt')
    stop = Path('tmp/member2') / (prefix + '.stop')
    stop.parent.mkdir(parents=True, exist_ok=True)
    with (out / 'interrupted.jsonl').open('w', encoding='utf-8') as log, (out / 'interrupted_stderr.txt').open('w', encoding='utf-8') as errors:
        process = subprocess.Popen(producer(name, 'interrupted', rate=10, count=100,
                                           extra=['--stop-file', str(stop)]), stdout=log, stderr=errors)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and process.poll() is None:
            if (out / 'interrupted.jsonl').read_text(encoding='utf-8').count('"event": "delivered"') >= 3:
                break
            time.sleep(0.1)
        stop.write_text('controlled integration stop', encoding='utf-8')
        code = process.wait(timeout=45)
    assert code == 130
    interrupted = json.loads((out / 'interrupted.json').read_text())
    assert interrupted['interrupted'] and interrupted['pending'] == 0
    assert 0 < interrupted['confirmed'] < 100
    restarted = execute(producer(name, 'restarted', count=10), 'restarted')
    consumed = consume(broker, name, interrupted['confirmed'] + 10, 30)
    assert consumed['status'] == 'passed'
    assert consumed['duplicate_ids'] > 0  # Replaying same CSV is deliberately not exactly once.
    write(out / 'restart_consumer.json', consumed)
    checks['interrupted'] = interrupted
    checks['restarted'] = restarted
    checks['replay_duplicates'] = consumed['duplicate_ids']
    write(out / 'integration_results.json', dict(status='passed', timestamp_utc=datetime.now(timezone.utc).isoformat(),
          python=sys.version, confluent_kafka=importlib.metadata.version('confluent-kafka'),
          jsonschema=importlib.metadata.version('jsonschema'), broker=broker, topic_prefix=prefix, checks=checks))
    write(out / 'integration_commands.json', commands)
    print(json.dumps({'status': 'passed', 'evidence': str(out), 'rates': [r['confirmed_per_second'] for r in performance]}))


if __name__ == '__main__':
    main()
