"""Non-destructive Kafka round trip on supply_chain_week5_test only."""
import argparse
from collections import Counter
import json
from pathlib import Path
import time
import uuid

from ingestion.consumer_check import verify_message
from ingestion.producer import parser as producer_parser, run
from ingestion.validate_events import EventValidator, records

TOPIC = 'supply_chain_week5_test'


def compare(expected, received):
    counts = Counter(received)
    return dict(missing_ids=sorted(set(expected) - set(received)),
                unexpected_ids=sorted(set(received) - set(expected)),
                duplicate_ids=sum(n - 1 for n in counts.values()),
                expected_count=len(expected), received_count=len(received), unique_ids=len(counts))


def integration(broker, source, timeout=15):
    from confluent_kafka import Consumer, TopicPartition, KafkaException, KafkaError
    from confluent_kafka.admin import AdminClient, NewTopic
    expected = []
    validator = EventValidator()
    for _, event, reason in records(source):
        if reason:
            raise ValueError(reason)
        validator.check(event)
        expected.append(event['event_id'])
    if len(expected) != 100:
        raise ValueError('Integration requires exactly 100 distinct valid events')
    admin = AdminClient({'bootstrap.servers': broker, 'socket.timeout.ms': int(timeout * 1000)})
    metadata = admin.list_topics(timeout=timeout)
    if TOPIC not in metadata.topics:
        try:
            admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)],
                                request_timeout=timeout)[TOPIC].result(timeout)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    consumer = Consumer({'bootstrap.servers': broker, 'group.id': 'member2-week5-' + uuid.uuid4().hex,
                         'enable.auto.commit': False, 'auto.offset.reset': 'error'})
    try:
        info = consumer.list_topics(TOPIC, timeout=timeout).topics[TOPIC]
        if info.error:
            raise RuntimeError('Test topic unavailable')
        starts, ends, offsets = {}, {}, {}
        partitions = []
        for p in sorted(info.partitions):
            partition = TopicPartition(TOPIC, p)
            _, high = consumer.get_watermark_offsets(partition, timeout=timeout)
            starts[p] = high
            partition.offset = high
            partitions.append(partition)
        consumer.assign(partitions)
        args = producer_parser().parse_args(['--input', str(source), '--topic', TOPIC,
            '--bootstrap-servers', broker, '--rate', '0', '--max-events', '100', '--deduplicate',
            '--delivery-timeout', str(timeout)])
        published = run(args)
        for partition in partitions:
            _, high = consumer.get_watermark_offsets(partition, timeout=timeout)
            ends[partition.partition] = high
        received, schema_errors, offset_errors = [], 0, 0
        positions = dict(starts)
        deadline = time.monotonic() + timeout
        while any(positions[p] < ends[p] for p in ends) and time.monotonic() < deadline:
            message = consumer.poll(min(1, max(0, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                raise RuntimeError('Kafka consume error')
            p, offset = message.partition(), message.offset()
            if offset >= ends[p]:
                positions[p] = ends[p]
                continue
            if offset != positions[p]:
                offset_errors += 1
            positions[p] = offset + 1
            offsets.setdefault(p, []).append(offset)
            try:
                received.append(verify_message(message)['event_id'])
            except (ValueError, TypeError, UnicodeError):
                schema_errors += 1
        comparison = compare(expected, received)
        passed = (published['status'] == 'completed' and published['confirmed'] == 100
                  and comparison['received_count'] == 100 and not comparison['duplicate_ids']
                  and not comparison['missing_ids'] and not comparison['unexpected_ids']
                  and not schema_errors and not offset_errors
                  and all(positions[p] >= ends[p] for p in ends)
                  and sum(ends[p] - starts[p] for p in ends) == 100)
        return dict(status='passed' if passed else 'failed', broker=broker, topic=TOPIC,
                    producer=published, comparison=comparison, start_offsets=starts, end_offsets=ends,
                    received_offsets=offsets, schema_errors=schema_errors, offset_errors=offset_errors)
    finally:
        consumer.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default='127.0.0.1:19092')
    parser.add_argument('--input', default='ingestion/fixtures/week5/valid_100.jsonl')
    parser.add_argument('--output', required=True)
    parser.add_argument('--timeout', type=float, default=15)
    args = parser.parse_args(argv)
    if args.timeout <= 0 or args.timeout > 60:
        parser.error('timeout must be in (0, 60]')
    path = Path(args.output)
    if path.exists():
        raise FileExistsError('Refusing to overwrite integration evidence')
    try:
        result = integration(args.bootstrap_servers, args.input, args.timeout)
    except Exception as error:
        result = dict(status='blocked_or_failed', broker=args.bootstrap_servers, topic=TOPIC,
                      error_type=type(error).__name__, detail=str(error))
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as handle:
        json.dump(result, handle, indent=2)
    print(json.dumps(result))
    return 0 if result['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
