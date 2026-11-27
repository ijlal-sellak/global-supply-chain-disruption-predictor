"""Append-only rejection journal and acknowledged replay. At-least-once, not transactional."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import uuid


def envelope(event, reason, source_topic, run_id, row):
    # Only retain allowlisted contract values after individually checking their shape.
    # Invalid arbitrary strings/raw malformed JSON may contain secrets: omit them.
    from ingestion.contract import validate_event
    original = None
    if isinstance(event, dict):
        try:
            validate_event(event)
            original = event
        except ValueError:
            original = None
    identifier = event.get('event_id') if isinstance(event, dict) else None
    if not isinstance(identifier, str) or not re.fullmatch(r'dataco-order-\d+', identifier):
        identifier = None
    return dict(rejection_id=str(uuid.uuid4()), event_id=identifier, original_payload=original,
                payload_omitted=original is None, rejected_at=datetime.now(timezone.utc).isoformat(),
                reason=reason, error_type='duplicate' if 'duplicate' in reason else 'contract_validation',
                source_topic=source_topic, run_id=run_id, schema_version='1.0', row=row)


def append_durable(path, item):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as handle:
        handle.write(json.dumps(item, ensure_ascii=False, allow_nan=False) + '\n')
        handle.flush()
        os.fsync(handle.fileno())


class DeadLetterQueue:
    """Single-writer journal. ACK sidecar is scoped by destination, replayable after outage."""
    def __init__(self, journal, topic, broker):
        if not topic.startswith('supply_chain_week6_'):
            raise ValueError('DLQ must use an isolated week6 topic')
        self.journal = Path(journal)
        self.topic = topic
        destination = hashlib.sha256((broker + '|' + topic).encode()).hexdigest()[:16]
        self.acks = Path(str(journal) + '.' + destination + '.acks.jsonl')
        self.confirmed = 0
        self.errors = 0

    def send(self, producer, item):
        def delivered(error, _message):
            if error:
                self.errors += 1
            else:
                append_durable(self.acks, {'rejection_id': item['rejection_id']})
                self.confirmed += 1
        try:
            producer.produce(self.topic, key=item['rejection_id'].encode(),
                             value=json.dumps(item).encode(), on_delivery=delivered)
            producer.poll(0)
        except BufferError:
            self.errors += 1

    def reject(self, producer, event, reason, source_topic, run_id, row):
        item = envelope(event, reason, source_topic, run_id, row)
        append_durable(self.journal, item)
        if producer is not None:
            self.send(producer, item)
        return item

    def replay(self, producer):
        acknowledged = set()
        if self.acks.exists():
            acknowledged = {json.loads(line)['rejection_id'] for line in self.acks.read_text(encoding='utf-8').splitlines()}
        attempted = 0
        if self.journal.exists():
            with self.journal.open(encoding='utf-8') as handle:
                for line in handle:
                    item = json.loads(line)
                    if item['rejection_id'] not in acknowledged:
                        self.send(producer, item)
                        attempted += 1
        return attempted


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--journal', required=True)
    p.add_argument('--topic', default='supply_chain_week6_dlq')
    p.add_argument('--bootstrap-servers', default='127.0.0.1:29092')
    args = p.parse_args()
    from confluent_kafka import Producer
    dlq = DeadLetterQueue(args.journal, args.topic, args.bootstrap_servers)
    producer = Producer({'bootstrap.servers': args.bootstrap_servers, 'enable.idempotence': True,
                         'acks': 'all', 'delivery.timeout.ms': 10000, 'request.timeout.ms': 5000})
    attempted = dlq.replay(producer)
    pending = producer.flush(12)
    result = dict(attempted=attempted, confirmed=dlq.confirmed, errors=dlq.errors, pending=pending)
    print(json.dumps(result))
    return int(bool(pending or dlq.errors or attempted != dlq.confirmed))


if __name__ == '__main__':
    raise SystemExit(main())
