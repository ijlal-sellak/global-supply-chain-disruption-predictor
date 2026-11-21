import copy
import json
from pathlib import Path

import pytest

from ingestion.contract import InvalidEvent, prepare_event, validate_event
from ingestion.producer import parser, run
from ingestion.validate_events import EventValidator, validate_file
from ingestion.week5_samples import samples, invalid_samples
from ingestion.week5_integration import compare


@pytest.fixture
def event():
    return samples(count=1)[0]


def write_events(path, events):
    path.write_text(''.join(json.dumps(e) + '\n' for e in events), encoding='utf-8')
    return path


def test_samples_reproducible_and_distinct():
    events = samples()
    assert events == samples()
    assert len({e['event_id'] for e in events}) == len(events) == 100
    validator = EventValidator()
    for event in events:
        validator.check(event)


@pytest.mark.parametrize('field', ['order_id', 'market', 'event_time', 'delay_hours'])
def test_missing_names_in_rejections(event, field):
    del event[field]
    with pytest.raises(InvalidEvent, match=field):
        validate_event(event)


@pytest.mark.parametrize('field,value', [('late_delivery_risk', 1.0), ('late_delivery_risk', True),
    ('order_id', 12), ('actual_shipping_days', '2'), ('actual_shipping_days', float('nan')),
    ('delay_hours', float('inf')), ('actual_shipping_days', -1),
    ('ingestion_time', '2026-11-21T00:00:00'), ('event_time', '2017-02-30T12:00:00'),
    ('order_time', '2018-01-01T12:00:00'), ('delay_hours', 999), ('delay_days', 999)])
def test_bad_values_rejected(event, field, value):
    event[field] = value
    with pytest.raises(InvalidEvent):
        validate_event(event)


def test_invalid_fixtures():
    for event in invalid_samples():
        with pytest.raises(InvalidEvent):
            validate_event(event)


def test_ids_stable_across_time_and_field_order(event):
    first = prepare_event(event, '2026-11-21T00:00:00Z')
    event.pop('event_id')
    second = prepare_event(dict(reversed(list(event.items()))), '2026-11-22T00:00:00Z')
    assert first['event_id'] == second['event_id']


def test_duplicate_vs_conflict(event):
    validator = EventValidator()
    validator.check(event)
    with pytest.raises(InvalidEvent, match='event_id: duplicate'):
        validator.check(dict(event, ingestion_time='2026-11-22T00:00:00Z'))
    with pytest.raises(InvalidEvent, match='conflicting duplicate'):
        validator.check(dict(event, market='Pacific Asia'))


def test_invalid_does_not_reserve_id(event):
    validator = EventValidator()
    with pytest.raises(InvalidEvent):
        validator.check(dict(event, delay_hours=999))
    validator.check(event)


def test_validate_outputs_and_bad_json(tmp_path, event):
    source = write_events(tmp_path / 'input.jsonl', [event, event, *invalid_samples()])
    with source.open('a') as handle:
        handle.write('not json\n[]\n')
    accepted, rejected = tmp_path / 'good.jsonl', tmp_path / 'bad.jsonl'
    result = validate_file(source, accepted, rejected)
    assert result == dict(read=10, accepted=1, rejected=9)
    assert len(accepted.read_text().splitlines()) == 1
    assert all(set(json.loads(line)) == {'row', 'reason'} for line in rejected.read_text().splitlines())
    with pytest.raises(FileExistsError):
        validate_file(source, accepted, rejected)


def test_jsonl_dry_run_100_without_kafka(tmp_path):
    source = write_events(tmp_path / 'input.jsonl', samples())
    args = parser().parse_args(['--input', str(source), '--dry-run', '--rate', '0', '--deduplicate'])
    stats = run(args, factory=lambda _: pytest.fail('dry-run used Kafka'))
    assert (stats['validated'], stats['confirmed'], stats['rejected']) == (100, 0, 0)
    assert stats['status'] == 'completed'


def test_dedup_opt_in_preserves_legacy_replay(tmp_path, event):
    source = write_events(tmp_path / 'input.jsonl', [event, event])
    args = parser().parse_args(['--input', str(source), '--dry-run', '--rate', '0',
                              '--rejects', str(tmp_path / 'rejects.jsonl')])
    assert run(args)['validated'] == 2
    args.deduplicate = True
    stats = run(args)
    assert stats['validated'] == stats['rejected'] == 1


def test_missing_ack_is_failure(tmp_path, event):
    class MissingAck:
        def produce(self, *args, **kwargs): pass
        def poll(self, timeout): pass
        def flush(self, timeout): return 0
    source = write_events(tmp_path / 'input.jsonl', [event])
    args = parser().parse_args(['--input', str(source), '--rate', '0'])
    stats = run(args, factory=lambda _: MissingAck())
    assert stats['enqueued'] == 1 and stats['confirmed'] == 0
    assert stats['status'] == 'failed'


def test_integration_comparison_checks_ids_not_just_counts():
    result = compare(['a', 'b', 'c'], ['a', 'a', 'wrong'])
    assert result['missing_ids'] == ['b', 'c']
    assert result['unexpected_ids'] == ['wrong']
    assert result['duplicate_ids'] == 1
