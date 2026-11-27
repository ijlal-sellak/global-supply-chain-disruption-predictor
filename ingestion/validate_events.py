"""Validate CSV or wire JSONL, with deterministic per-run duplicate detection."""
import argparse
import csv
import json
from pathlib import Path
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.contract import InvalidEvent, prepare_event, validate_event


def records(path, include_invalid=False):
    """Yield (physical row, event, safe error); invalid JSON does not stop replay."""
    path = Path(path)
    with path.open(encoding='utf-8-sig', newline='') as handle:
        if path.suffix.lower() in ('.jsonl', '.ndjson'):
            for line, content in enumerate(handle, 1):
                event = None
                try:
                    event = json.loads(content)
                    validate_event(event)
                    yield line, event, None
                except (ValueError, TypeError) as error:
                    reason = str(error) if isinstance(error, InvalidEvent) else 'event: invalid JSON'
                    yield line, event if include_invalid else None, reason
        else:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or 'order_id' not in reader.fieldnames:
                raise ValueError('CSV header missing order_id')
            for line, row in enumerate(reader, 2):
                try:
                    yield line, prepare_event(row), None
                except InvalidEvent as error:
                    yield line, None, str(error)


class EventValidator:
    """First valid occurrence wins; ingestion_time does not change identity."""
    def __init__(self):
        self.seen = {}

    def check(self, event):
        payload = validate_event(event)
        business = {k: v for k, v in event.items() if k not in ('ingestion_time', '_metadata')}
        fingerprint = json.dumps(business, sort_keys=True, allow_nan=False, separators=(',', ':'))
        identifier = event['event_id']
        if identifier in self.seen:
            rule = 'duplicate' if self.seen[identifier] == fingerprint else 'conflicting duplicate'
            raise InvalidEvent(f'event_id: {rule}')
        self.seen[identifier] = fingerprint
        return payload


def validate_file(source, accepted, rejected):
    paths = [Path(p).resolve() for p in (source, accepted, rejected)]
    if len(set(paths)) != 3:
        raise ValueError('Input and output paths must differ')
    if any(p.exists() for p in paths[1:]):
        raise FileExistsError('Refusing to overwrite validation output')
    for path in paths[1:]:
        path.parent.mkdir(parents=True, exist_ok=True)
    validator = EventValidator()
    stats = dict(read=0, accepted=0, rejected=0)
    with paths[1].open('x', encoding='utf-8') as good, paths[2].open('x', encoding='utf-8') as bad:
        for line, event, reason in records(source):
            stats['read'] += 1
            try:
                if reason:
                    raise InvalidEvent(reason)
                payload = validator.check(event)
            except InvalidEvent as error:
                stats['rejected'] += 1
                bad.write(json.dumps(dict(row=line, reason=str(error))) + '\n')
            else:
                stats['accepted'] += 1
                good.write(payload + '\n')
    return stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', required=True)
    parser.add_argument('--accepted', required=True)
    parser.add_argument('--rejected', required=True)
    args = parser.parse_args(argv)
    stats = validate_file(args.input, args.accepted, args.rejected)
    print(json.dumps(stats))
    return 1 if stats['rejected'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
