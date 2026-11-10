"""Read-only dataset validation and small explicitly synthetic contract fixtures."""
import csv
import json
from pathlib import Path
from ingestion.contract import InvalidEvent, prepare_event, validate_event


def main():
    out = Path('docs/evidence/week4_member2')
    out.mkdir(parents=True, exist_ok=True)
    counts = {'read': 0, 'valid': 0, 'invalid': 0}
    with Path('ingestion/data/processed/events.csv').open(encoding='utf-8-sig', newline='') as handle:
        for row in csv.DictReader(handle):
            counts['read'] += 1
            try:
                prepare_event(row)
                counts['valid'] += 1
            except InvalidEvent:
                counts['invalid'] += 1
    (out / 'full_contract_validation.json').write_text(json.dumps(counts, indent=2), encoding='utf-8')
    row = dict(order_id='900001', event_id='dataco-order-900001', event_time='2017-01-03T12:00:00',
               order_time='2017-01-01T12:00:00', shipping_time='2017-01-03T12:00:00', actual_shipping_days='2',
               scheduled_shipping_days='3', delay_days='-1', delay_hours='-24', late_delivery_risk='0',
               delivery_status='Advance shipping', shipping_mode='Standard Class', destination_country='France',
               destination_region='Western Europe', market='Europe')
    nullable = dict(row, order_id='900002', event_id='dataco-order-900002',
                    late_delivery_risk='', destination_country='', actual_shipping_days='')
    bad = dict(row, order_id='900003', event_id='dataco-order-900003', event_time='2017-02-30T12:00:00')
    fixtures = Path('ingestion/fixtures')
    fixtures.mkdir(exist_ok=True)
    with (fixtures / 'synthetic_events.csv').open('w', newline='', encoding='utf-8') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(row))
        writer.writeheader()
        writer.writerows([row, nullable, bad, row])
    with (fixtures / 'valid_events.jsonl').open('w', encoding='utf-8') as handle:
        for item in (row, nullable):
            handle.write(validate_event(prepare_event(item, '2026-11-10T08:00:00Z')) + '\n')
    print(json.dumps(counts))
    if counts['invalid']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
