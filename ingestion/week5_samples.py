"""Generate synthetic, reproducible fixtures using the existing DataCo contract."""
import argparse
import copy
import json
from pathlib import Path
import random

from ingestion.contract import prepare_event


def samples(seed=42, count=100):
    rng = random.Random(seed)
    events = []
    for index in range(count):
        actual, scheduled = rng.randrange(1, 7), rng.randrange(1, 5)
        row = dict(order_id=str(950000 + index), event_time=f'2017-01-{actual+1:02d}T12:00:00',
                   order_time='2017-01-01T12:00:00', shipping_time=f'2017-01-{actual+1:02d}T12:00:00',
                   actual_shipping_days=actual, scheduled_shipping_days=scheduled,
                   delay_days=actual-scheduled, delay_hours=(actual-scheduled)*24,
                   late_delivery_risk=int(actual > scheduled),
                   delivery_status='Late delivery' if actual > scheduled else 'Shipping on time',
                   shipping_mode='Standard Class', destination_country='France',
                   destination_region='Western Europe', market='Europe')
        events.append(prepare_event(row, now='2026-11-21T00:00:00Z'))
    return events


def invalid_samples():
    base = samples(count=1)[0]
    bad = []
    for field, value in [('actual_shipping_days', 'two'), ('event_time', '2017-02-30T12:00:00'),
                         ('delay_hours', 999), ('order_id', 123), ('late_delivery_risk', True)]:
        event = copy.deepcopy(base)
        event[field] = value
        bad.append(event)
    event = copy.deepcopy(base)
    del event['market']
    bad.append(event)
    return bad


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args()
    directory = Path(args.output)
    directory.mkdir(parents=True, exist_ok=True)
    names = ['valid_100.jsonl', 'invalid.jsonl', 'duplicates.jsonl']
    if any((directory / name).exists() for name in names):
        raise FileExistsError('Refusing to overwrite fixtures')
    events = samples(args.seed)
    conflict = dict(events[0], market='Pacific Asia')
    for name, values in zip(names, [events, invalid_samples(), [events[0], events[0], conflict]]):
        with (directory / name).open('x', encoding='utf-8') as handle:
            for event in values:
                handle.write(json.dumps(event, ensure_ascii=False, allow_nan=False) + '\n')
    print(json.dumps(dict(seed=args.seed, valid=len(events), invalid=6, duplicate_cases=3)))


if __name__ == '__main__':
    main()
