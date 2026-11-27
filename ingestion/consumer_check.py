"""Consume and validate messages, Kafka keys, uniqueness and partition offsets."""
import argparse
import json
from pathlib import Path
import sys
import time
import uuid

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.contract import validate_event


def verify_message(message):
    event = json.loads(message.value().decode('utf-8'))
    validate_event(event)
    if message.key() != event['event_id'].encode('utf-8'):
        raise ValueError('Kafka key differs from event_id')
    return event


def consume(broker, topic, count=100, timeout=30):
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({'bootstrap.servers': broker, 'group.id': 'member2-check-' + uuid.uuid4().hex,
                         'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    offsets = {}
    identifiers = set()
    duplicates = 0
    seen = 0
    watermarks = {}
    try:
        metadata = consumer.list_topics(topic, timeout=timeout)
        info = metadata.topics[topic]
        if info.error:
            raise RuntimeError('Topic unavailable')
        partitions = [TopicPartition(topic, p) for p in sorted(info.partitions)]
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(partition, timeout=timeout)
            watermarks[str(partition.partition)] = {'low': low, 'high': high}
            partition.offset = low
        consumer.assign(partitions)
        deadline = time.monotonic() + timeout
        while seen < count and time.monotonic() < deadline:
            message = consumer.poll(min(1, max(0, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                raise RuntimeError('Kafka consume error')
            event = verify_message(message)
            if event['event_id'] in identifiers:
                duplicates += 1
            identifiers.add(event['event_id'])
            partition = str(message.partition())
            previous = offsets.get(partition)
            if previous and message.offset() <= previous['last']:
                raise ValueError('Non-increasing partition offset')
            offsets[partition] = {'first': previous['first'] if previous else message.offset(),
                                  'last': message.offset(), 'count': (previous['count'] if previous else 0) + 1}
            seen += 1
    finally:
        consumer.close()
    result = dict(topic=topic, requested=count, consumed=seen, unique_ids=len(identifiers),
                  duplicate_ids=duplicates, offsets=offsets, watermarks=watermarks,
                  status='passed' if seen == count else 'failed')
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--broker', '--bootstrap-servers', dest='broker', default='localhost:9092')
    p.add_argument('--topic', default='supply_chain_events')
    p.add_argument('--count', type=int, default=10)
    p.add_argument('--timeout', type=float, default=30)
    p.add_argument('--output')
    args = p.parse_args(argv)
    if args.count < 1 or args.timeout <= 0:
        p.error('count and timeout must be positive')
    result = consume(args.broker, args.topic, args.count, args.timeout)
    if args.output:
        path = Path(args.output)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))
    return 0 if result['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
