"""Fast tests; no broker, network or fault injection by default."""
import json
from pathlib import Path
import pytest
from ingestion.metrics import quantile, summarize, producer_config
from ingestion.dlq import DeadLetterQueue, envelope
from ingestion.producer import parser, run
from ingestion.validate_events import records, EventValidator
from ingestion.contract import InvalidEvent


def event():
    return json.loads(Path('ingestion/fixtures/week5/valid_100.jsonl').read_text().splitlines()[0])


def test_latency_interpolation_and_empty():
    assert summarize([])['p95_ms'] is None
    assert quantile([40, 10, 30, 20], .5) == 25
    assert quantile([0, 100], .95) == 95
    assert summarize([1, 3])['mean_ms'] == 2


@pytest.mark.parametrize('profile', ['baseline', 'reliability', 'throughput'])
def test_profiles_preserve_ack_idempotence(profile):
    config = producer_config(parser().parse_args(['--profile', profile]))
    assert config['acks'] == 'all' and config['enable.idempotence'] is True
    if profile == 'throughput':
        assert config['compression.type'] == 'lz4' and config['linger.ms'] == 20
    if profile == 'reliability':
        assert config['max.in.flight.requests.per.connection'] == 1


def test_dlq_safe_payload_and_identifier():
    item = envelope(dict(event(), password='secret'), 'event: schema/additionalProperties', 'topic', 'run', 1)
    assert item['original_payload'] is None and 'secret' not in json.dumps(item)
    assert envelope(event(), 'event_id: duplicate', 'topic', 'run', 1)['original_payload'] == event()
    assert envelope({'event_id': 'secret'}, 'event', 'topic', 'run', 1)['event_id'] is None


class Fake:
    def __init__(self, fail=False):
        self.sent = []
        self.fail = fail
    def produce(self, topic, key, value, on_delivery):
        self.sent.append(json.loads(value))
        on_delivery(object() if self.fail else None, None)
    def poll(self, _):
        pass


def test_dlq_fallback_replay_ack_and_destination(tmp_path):
    path = tmp_path / 'journal.jsonl'
    queue = DeadLetterQueue(path, 'supply_chain_week6_dlq', 'localhost:29092')
    queue.reject(None, None, 'event: invalid JSON', 'supply_chain_week6_test', 'run', 1)
    failed = Fake(fail=True)
    assert queue.replay(failed) == 1
    assert queue.confirmed == 0 and queue.errors == 1
    recovered = Fake()
    assert queue.replay(recovered) == 1 and queue.confirmed == 1
    assert queue.replay(recovered) == 0
    other = DeadLetterQueue(path, 'supply_chain_week6_dlq', 'other:29092')
    assert other.replay(Fake()) == 1


@pytest.mark.parametrize('mutation', [
    lambda e: e.pop('order_id'), lambda e: e.pop('event_id'),
    lambda e: e.update(actual_shipping_days='bad'),
    lambda e: e.update(late_delivery_risk=8),
    lambda e: e.update(event_time='2026-02-30T12:00:00'),
    lambda e: e.update(extra='not_contract')])
def test_dlq_invalid_cases_and_valid_continuation(tmp_path, mutation):
    invalid = event(); mutation(invalid)
    source = tmp_path / 'input.jsonl'
    source.write_text(json.dumps(invalid) + '\n' + json.dumps(event()) + '\n', encoding='utf-8')
    args = parser().parse_args(['--input', str(source), '--dry-run', '--quiet', '--rate', '0',
        '--dlq-topic', 'supply_chain_week6_dlq', '--dlq-journal', str(tmp_path / 'journal.jsonl'),
        '--rejects', str(tmp_path / 'rejects.jsonl')])
    stats = run(args)
    assert stats['rejected'] == 1 and stats['validated'] == 1
    assert stats['dlq_durable_fallback']
    assert json.loads((tmp_path / 'journal.jsonl').read_text())['reason']


def test_malformed_json_recovery(tmp_path):
    source = tmp_path / 'broken.jsonl'
    source.write_text('{not-json\n' + json.dumps(event()) + '\n')
    rows = list(records(source, include_invalid=True))
    assert rows[0][2] == 'event: invalid JSON' and rows[1][2] is None


def test_replay_dedup_scope():
    validator = EventValidator()
    validator.check(event())
    with pytest.raises(InvalidEvent, match='duplicate'):
        validator.check(event())
    EventValidator().check(event())  # a new run is intentionally not a persistent deduplicator


def test_member3_schema_compatibility():
    from ingestion.contract_week6 import inspect_schema
    result = inspect_schema()
    assert result['status'] == 'passed' and len(result['fields']) == 16


def test_benchmark_rejects_shared_topics():
    from ingestion.benchmark import ensure_topic
    with pytest.raises(ValueError, match='isolated'):
        ensure_topic('unused:9092', 'supply_chain_events')


@pytest.mark.parametrize('option,value', [('--rate', 'nan'), ('--rate', '-1'),
    ('--consumer-delay', 'inf'), ('--consume-timeout', '0'), ('--delivery-timeout', '0'), ('--records', '0')])
def test_benchmark_invalid_limits(option, value):
    from ingestion.benchmark import parser as benchmark_parser, validate_arguments
    args = benchmark_parser().parse_args(['--input', 'unused', '--output', 'unused', option, value])
    with pytest.raises(ValueError):
        validate_arguments(args)


def test_benchmark_refuses_overwrite_before_network(tmp_path):
    from ingestion.benchmark import parser as benchmark_parser, run_benchmark
    output = tmp_path / 'exists.json'
    output.write_text('preserve')
    args = benchmark_parser().parse_args(['--input', 'unused', '--output', str(output)])
    with pytest.raises(FileExistsError):
        run_benchmark(args)
    assert output.read_text() == 'preserve'
