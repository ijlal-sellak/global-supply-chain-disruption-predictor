"""Read committed group offsets and topic high watermarks without consuming records."""
import argparse
import json
from confluent_kafka import Consumer, TopicPartition


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bootstrap-servers', default='127.0.0.1:29092')
    p.add_argument('--topic', required=True)
    p.add_argument('--group', required=True)
    args = p.parse_args()
    c = Consumer({'bootstrap.servers': args.bootstrap_servers, 'group.id': args.group,
                  'enable.auto.commit': False})
    try:
        metadata = c.list_topics(args.topic, timeout=10).topics[args.topic]
        if metadata.error:
            raise RuntimeError('Topic unavailable')
        partitions = [TopicPartition(args.topic, p) for p in sorted(metadata.partitions)]
        positions = c.committed(partitions, timeout=10)
        rows = []
        for part in positions:
            low, high = c.get_watermark_offsets(part, timeout=10)
            rows.append(dict(partition=part.partition, low=low, high=high,
                             committed=part.offset if part.offset >= 0 else None,
                             lag=max(0, high - part.offset) if part.offset >= 0 else None))
        print(json.dumps(rows))
    finally:
        c.close()


if __name__ == '__main__':
    main()
