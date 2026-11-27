"""Unit tests: no Kafka broker or Docker required."""
import csv
import json
from pathlib import Path
import threading

import pytest

from ingestion.contract import InvalidEvent, prepare_event, validate_event
from ingestion.consumer_check import verify_message
from ingestion.prepare_data import COLS, prepare
from ingestion.producer import main, parser, run


@pytest.fixture
def row():
    return dict(order_id='900001', event_id='dataco-order-900001',
                event_time='2017-01-03T12:00:00', order_time='2017-01-01T12:00:00',
                shipping_time='2017-01-03T12:00:00', actual_shipping_days='2',
                scheduled_shipping_days='3', delay_days='-1', delay_hours='-24',
                late_delivery_risk='0', delivery_status='Advance shipping',
                shipping_mode='Standard Class', destination_country='France',
                destination_region='Western Europe', market='Europe')


def csv_file(tmp_path, rows):
    path = tmp_path / 'events.csv'
    with path.open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return path


def arguments(tmp_path, rows, *extras):
    return parser().parse_args(['--input', str(csv_file(tmp_path, rows)), '--rate', '0',
                               '--rejects', str(tmp_path / 'rejects.jsonl'), *extras])


def test_prepare_raw_deduplicates_and_drops_pii(tmp_path):
    import pandas as pd
    source = dict(zip(COLS, [7, '1/1/2017 12:00', '1/3/2017 12:00', 2, 3, 0,
                            'Advance shipping', 'Standard Class', 'France', 'Western Europe', 'Europe']))
    source['Customer Email'] = 'private@example.invalid'
    path = tmp_path / 'raw.csv'
    pd.DataFrame([source, source]).to_csv(path, index=False)
    result = prepare(path, tmp_path / 'prepared.csv')
    assert len(result) == 1
    assert result.iloc[0].event_id == 'dataco-order-7'
    assert 'Customer Email' not in result.columns
    assert result.iloc[0].delay_hours == -24


def test_stable_identifier_and_json(row):
    first = prepare_event(row, '2026-11-10T10:00:00Z')
    row.pop('event_id')
    second = prepare_event(row, '2026-11-10T11:00:00Z')
    assert first['event_id'] == second['event_id']
    assert first['ingestion_time'] != second['ingestion_time']
    assert json.loads(validate_event(first)) == first
    assert type(first['actual_shipping_days']) is float


@pytest.mark.parametrize('field', ['order_id', 'event_time'])
def test_required_missing(row, field):
    row.pop(field)
    with pytest.raises(InvalidEvent):
        prepare_event(row)


@pytest.mark.parametrize('field,value', [
    ('event_time', '2017-02-30T12:00:00'), ('event_time', '2017-01-03'),
    ('event_id', 'dataco-order-999'), ('late_delivery_risk', '2'),
    ('late_delivery_risk', '0.5'), ('actual_shipping_days', 'NaN'),
    ('delay_days', 'Infinity'), ('scheduled_shipping_days', '-1'),
    ('order_id', 'person@example.invalid'), ('delay_hours', 'abc')])
def test_invalid_fields(row, field, value):
    row[field] = value
    with pytest.raises(InvalidEvent):
        prepare_event(row)


def test_nullable_fields_and_pii_allowlist(row):
    row['late_delivery_risk'] = ''
    row['destination_country'] = ''
    row['actual_shipping_days'] = ''
    row['Customer Email'] = 'private@example.invalid'
    event = prepare_event(row)
    assert event['late_delivery_risk'] is None
    assert event['destination_country'] is None
    assert event['actual_shipping_days'] is None
    assert 'private' not in validate_event(event)


@pytest.mark.parametrize('change', [lambda e: e.update(extra='secret'),
                                   lambda e: e.update(late_delivery_risk=True),
                                   lambda e: e.update(ingestion_time='2026-11-10T10:00:00'),
                                   lambda e: e.update(order_id=3),
                                   lambda e: e.pop('market')])
def test_wire_contract_strict(row, change):
    event = prepare_event(row)
    change(event)
    with pytest.raises(InvalidEvent):
        validate_event(event)


def test_legacy_without_metadata(row):
    event = prepare_event(row)
    event.pop('_metadata')
    validate_event(event)


def test_dry_run_skips_invalid_continues_and_redacts(row, tmp_path):
    bad = dict(row, order_id='private@example.invalid')
    args = arguments(tmp_path, [row, bad, row], '--dry-run')
    result = run(args, factory=lambda _: pytest.fail('Kafka must not be constructed'))
    assert result['validated'] == 2 and result['rejected'] == 1
    assert result['confirmed'] == 0 and result['status'] == 'completed_with_rejections'
    rejects = Path(args.rejects).read_text()
    assert 'private' not in rejects and json.loads(rejects)['row'] == 3


def test_cli_aliases_and_environment(monkeypatch):
    monkeypatch.setenv('KAFKA_BOOTSTRAP_SERVERS', 'env:1234')
    assert parser().parse_args([]).broker == 'env:1234'
    args = parser().parse_args(['--bootstrap-servers', 'cli:12', '--max-events', '7'])
    assert (args.broker, args.limit) == ('cli:12', 7)


@pytest.mark.parametrize('args', [['--rate', '-1'], ['--rate', 'nan'], ['--max-events', '-1'],
                                 ['--delivery-timeout', '0'], ['--backoff', 'inf']])
def test_cli_invalid(args):
    with pytest.raises(SystemExit) as error:
        main(args)
    assert error.value.code == 2


class Message:
    def __init__(self, event=None, key=None):
        self.event = event
        self.kafka_key = key
    def partition(self):
        return 0
    def offset(self):
        return 0
    def value(self):
        return validate_event(self.event).encode()
    def key(self):
        return self.kafka_key or self.event['event_id'].encode()


class FakeProducer:
    def __init__(self, failures=0, delivery_error=False, pending=0):
        self.failures = failures
        self.delivery_error = delivery_error
        self.pending = pending
        self.messages = []
    def produce(self, topic, key, value, on_delivery):
        if self.failures:
            self.failures -= 1
            raise BufferError()
        self.messages.append((topic, key, json.loads(value)))
        error = type('Error', (), {'code': lambda self: -192})() if self.delivery_error else None
        on_delivery(error, Message())
    def poll(self, timeout):
        pass
    def flush(self, timeout):
        return self.pending


def test_publish_mock_retries_and_confirmation(row, tmp_path):
    fake = FakeProducer(failures=1)
    args = arguments(tmp_path, [row], '--backoff', '0.001')
    configs = []
    def factory(config):
        configs.append(config)
        return fake
    result = run(args, factory=factory)
    assert result['confirmed'] == 1 and result['retries'] == 1
    assert fake.messages[0][1] == row['event_id'].encode()
    assert configs[0]['enable.idempotence'] and configs[0]['acks'] == 'all'


@pytest.mark.parametrize('fake', [FakeProducer(failures=20), FakeProducer(delivery_error=True), FakeProducer(pending=1)])
def test_failures_not_success(row, tmp_path, fake):
    result = run(arguments(tmp_path, [row], '--backoff', '0.001', '--retries', '1'), factory=lambda _: fake)
    assert result['status'] == 'failed'


def test_missing_file_reports_failure(tmp_path):
    args = parser().parse_args(['--input', str(tmp_path / 'absent.csv'), '--dry-run'])
    assert run(args)['status'] == 'failed'


def test_stop_before_publish_and_zero_limit(row, tmp_path):
    stop = threading.Event()
    stop.set()
    assert run(arguments(tmp_path, [row], '--dry-run'), stop=stop)['status'] == 'interrupted'
    assert run(arguments(tmp_path, [row], '--dry-run', '--limit', '0'))['read'] == 0


def test_verify_consumed_message(row):
    event = prepare_event(row)
    assert verify_message(Message(event)) == event
    with pytest.raises(ValueError):
        verify_message(Message(event, b'wrong-key'))


def test_constructor_connection_error(row, tmp_path):
    def fail(config):
        raise RuntimeError('private connection detail')
    result = run(arguments(tmp_path, [row]), factory=fail)
    assert result['status'] == 'failed' and result['fatal_error'] == 'RuntimeError'


@pytest.mark.parametrize('value', [True, 0.5])
def test_native_numeric_target_not_coerced(row, value):
    row['late_delivery_risk'] = value
    with pytest.raises(InvalidEvent):
        prepare_event(row)


def test_consumed_non_json_rejected():
    message = type('BadMessage', (), {'value': lambda self: b'not json'})()
    with pytest.raises(ValueError):
        verify_message(message)


def test_unknown_schema_version(row):
    event = prepare_event(row)
    event['_metadata']['schema_version'] = '2.0'
    with pytest.raises(InvalidEvent):
        validate_event(event)


def test_float_label_wire_rejected_for_spark_integer(row):
    event = prepare_event(row)
    event['late_delivery_risk'] = 1.0
    with pytest.raises(InvalidEvent):
        validate_event(event)
