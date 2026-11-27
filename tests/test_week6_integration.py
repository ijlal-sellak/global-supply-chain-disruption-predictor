"""Opt-in real Kafka tests: WEEK6_KAFKA=1; uses only the dedicated local broker."""
import json
import os
from pathlib import Path
import time
import uuid
import pytest
from ingestion.benchmark import ensure_topic, consumer, parser as benchmark_parser, run_benchmark
from ingestion.producer import parser, run
from ingestion.dlq import DeadLetterQueue
from ingestion.validate_events import EventValidator
from ingestion.contract import InvalidEvent

pytestmark = pytest.mark.skipif(os.getenv('WEEK6_KAFKA') != '1', reason='Opt-in real Kafka: WEEK6_KAFKA=1')
BROKER = '127.0.0.1:29092'


def read(topic, expected, start=0):
    from confluent_kafka import TopicPartition
    c = consumer(BROKER, uuid.uuid4().hex)
    values = []
    try:
        c.assign([TopicPartition(topic, 0, start)])
        deadline = time.monotonic() + 20
        while len(values) < expected and time.monotonic() < deadline:
            message = c.poll(.1)
            if message and not message.error():
                values.append(json.loads(message.value()))
    finally:
        c.close()
    assert len(values) == expected
    return values


def test_real_roundtrip(tmp_path):
    args = benchmark_parser().parse_args(['--input', 'ingestion/fixtures/week5/valid_100.jsonl',
        '--output', str(tmp_path / 'roundtrip.json'), '--run-id', 'test-' + uuid.uuid4().hex])
    result = run_benchmark(args)
    assert result['status'] == 'passed' and result['lag_final'] == 0


def test_real_dlq_and_local_outage_recovery(tmp_path):
    from confluent_kafka import Producer
    suffix = uuid.uuid4().hex[:8]
    topic = 'supply_chain_week6_valid_' + suffix
    dlq_topic = 'supply_chain_week6_dlq'
    ensure_topic(BROKER, topic); ensure_topic(BROKER, dlq_topic)
    from confluent_kafka import TopicPartition
    c = consumer(BROKER, suffix)
    try:
        c.list_topics(dlq_topic, timeout=10)
        _, dlq_start = c.get_watermark_offsets(TopicPartition(dlq_topic, 0), timeout=10)
    finally:
        c.close()
    good = json.loads(Path('ingestion/fixtures/week5/valid_100.jsonl').read_text().splitlines()[0])
    invalids = []
    for field, value in [('actual_shipping_days', 'bad'), ('late_delivery_risk', 7),
                         ('event_time', '2026-02-30T00:00:00'), ('extra_field', 'private')]:
        invalids.append(dict(good, **{field: value}))
    for field in ('event_id', 'order_id'):
        item = dict(good); item.pop(field); invalids.append(item)
    source = tmp_path / 'cases.jsonl'
    source.write_text('{malformed\n' + '\n'.join(json.dumps(e) for e in invalids + [good]) + '\n')
    journal = tmp_path / 'dlq.jsonl'
    args = parser().parse_args(['--input', str(source), '--broker', BROKER, '--topic', topic,
        '--rate', '0', '--quiet', '--run-id', suffix, '--dlq-topic', dlq_topic,
        '--dlq-journal', str(journal), '--rejects', str(tmp_path / 'rejects.jsonl')])
    result = run(args)
    assert result['confirmed'] == 1 and result['rejected'] == result['dlq_confirmed'] == 7
    assert len(read(topic, 1)) == 1
    rejected = read(dlq_topic, 7, dlq_start)
    assert len({e['rejection_id'] for e in rejected}) == 7
    assert all(e['reason'] and e['run_id'] == suffix for e in rejected)
    # A real unreachable endpoint demonstrates the durable fallback without stopping other brokers.
    unavailable = Producer({'bootstrap.servers': '127.0.0.1:29999', 'delivery.timeout.ms': 1000,
                            'request.timeout.ms': 1000})
    queue = DeadLetterQueue(tmp_path / 'outage.jsonl', dlq_topic, BROKER)
    queue.reject(unavailable, None, 'event: invalid JSON', topic, suffix, 1)
    unavailable.flush(3)
    assert queue.confirmed == 0 and queue.errors == 1 and queue.journal.exists()
    recovered = Producer({'bootstrap.servers': BROKER, 'enable.idempotence': True})
    assert queue.replay(recovered) == 1
    assert recovered.flush(15) == 0 and queue.confirmed == 1
    assert queue.replay(recovered) == 0
    proof = dict(status='passed', run_id=suffix, normal_confirmed=1, invalid_cases=7,
                 dlq_confirmed=7, fallback_durable=1, fallback_replayed=1, repeat_replay=0)
    print('DLQ_PROOF ' + json.dumps(proof))


def test_real_replay_duplicates_and_consumer_dedup(tmp_path):
    topic = 'supply_chain_week6_replay_' + uuid.uuid4().hex[:8]
    ensure_topic(BROKER, topic)
    args = parser().parse_args(['--input', 'ingestion/fixtures/week5/valid_100.jsonl',
        '--topic', topic, '--broker', BROKER, '--rate', '0', '--quiet', '--deduplicate'])
    assert run(args)['confirmed'] == 100
    assert run(args)['confirmed'] == 100
    values = read(topic, 200)
    validator = EventValidator(); duplicates = 0
    for value in values:
        try:
            validator.check(value)
        except InvalidEvent:
            duplicates += 1
    assert duplicates == 100 and len(validator.seen) == 100
    print('REPLAY_PROOF ' + json.dumps(dict(status='passed', messages=200, unique=100,
          kafka_duplicates=100, consumer_rejected_duplicates=100, exactly_once=False)))


def test_real_unreachable_delivery_is_reported():
    args = parser().parse_args(['--input', 'ingestion/fixtures/week5/valid_100.jsonl',
        '--topic', 'supply_chain_week6_unavailable', '--broker', '127.0.0.1:29999',
        '--rate', '0', '--quiet', '--max-events', '1', '--delivery-timeout', '1'])
    result = run(args)
    assert result['status'] == 'failed' and result['confirmed'] == 0
    assert result['delivery_errors'] == 1 and result['pending'] == 0
