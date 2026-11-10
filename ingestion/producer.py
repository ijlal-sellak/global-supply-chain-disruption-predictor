"""Replay prepared DataCo CSV with bounded retries and delivery evidence."""
import argparse
import csv
import json
import math
import os
from pathlib import Path
import signal
import sys
import threading
import time

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.contract import InvalidEvent, prepare_event, validate_event


def emit(kind, **fields):
    print(json.dumps({'event': kind, **fields}, ensure_ascii=False, allow_nan=False), flush=True)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', default=os.getenv('INGESTION_INPUT', 'ingestion/data/processed/events.csv'))
    p.add_argument('--broker', '--bootstrap-servers', dest='broker', default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'))
    p.add_argument('--topic', default=os.getenv('KAFKA_TOPIC', 'supply_chain_events'))
    p.add_argument('--rate', type=float, default=os.getenv('INGESTION_RATE', '5'), help='events/second; 0 = unlimited')
    p.add_argument('--limit', '--max-events', dest='limit', type=int, default=100, help='maximum input rows examined; 0 = none')
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--retries', type=int, default=5, help='local enqueue retries; network retries handled by librdkafka')
    p.add_argument('--backoff', type=float, default=0.2)
    p.add_argument('--delivery-timeout', type=float, default=30)
    p.add_argument('--rejects', default='tmp/member2/rejects.jsonl')
    p.add_argument('--stats', help='write final JSON statistics')
    p.add_argument('--stop-file', help='stop gracefully when this file exists; also supports SIGINT/SIGTERM')
    return p


def run(args, factory=None, stop=None):
    stop = stop or threading.Event()
    stats = dict(read=0, validated=0, rejected=0, enqueued=0, confirmed=0,
                 delivery_errors=0, enqueue_errors=0, retries=0, pending=0, interrupted=False,
                 dry_run=args.dry_run, topic=args.topic)
    started = time.monotonic()
    producer = None
    fatal = None

    def stopping():
        return stop.is_set() or bool(args.stop_file and Path(args.stop_file).exists())

    def wait(seconds):
        deadline = time.monotonic() + seconds
        while not stopping() and time.monotonic() < deadline:
            duration = min(0.1, max(0, deadline - time.monotonic()))
            if producer is not None:
                producer.poll(duration)
            else:
                stop.wait(duration)

    def delivered(error, message):
        if error:
            stats['delivery_errors'] += 1
            emit('delivery_failed', code=error.code())
        else:
            stats['confirmed'] += 1
            emit('delivered', partition=message.partition(), offset=message.offset())

    try:
        if not args.dry_run:
            if factory is None:
                from confluent_kafka import Producer
                factory = Producer
            producer = factory({'bootstrap.servers': args.broker, 'client.id': 'dataco-replay-week4',
                                'acks': 'all', 'enable.idempotence': True,
                                'delivery.timeout.ms': int(args.delivery_timeout * 1000),
                                'request.timeout.ms': min(10000, int(args.delivery_timeout * 1000)),
                                'retry.backoff.ms': max(1, int(args.backoff * 1000)),
                                'retry.backoff.max.ms': max(1000, int(args.backoff * 1000)),
                                'reconnect.backoff.ms': 100, 'reconnect.backoff.max.ms': 2000})
        next_due = time.monotonic()
        with open(args.input, newline='', encoding='utf-8-sig') as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames or 'order_id' not in reader.fieldnames:
                raise ValueError('CSV header missing order_id')
            for row_number, row in enumerate(reader, start=2):
                if stats['read'] >= args.limit or stopping():
                    break
                stats['read'] += 1
                try:
                    event = prepare_event(row)
                    payload = validate_event(event)
                except InvalidEvent as error:
                    stats['rejected'] += 1
                    rejected = {'row': row_number, 'reason': str(error)}
                    destination = Path(args.rejects)
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    with destination.open('a', encoding='utf-8') as rejected_file:
                        rejected_file.write(json.dumps(rejected) + '\n')
                    emit('rejected', **rejected)
                    continue
                stats['validated'] += 1
                if args.rate:
                    wait(max(0, next_due - time.monotonic()))
                if stopping():
                    break
                if producer is not None:
                    for attempt in range(args.retries + 1):
                        try:
                            producer.produce(args.topic, key=event['event_id'].encode('utf-8'),
                                             value=payload.encode('utf-8'), on_delivery=delivered)
                            stats['enqueued'] += 1
                            producer.poll(0)
                            break
                        except BufferError:
                            if attempt == args.retries:
                                stats['enqueue_errors'] += 1
                                emit('enqueue_failed', reason='queue_full')
                                break
                            stats['retries'] += 1
                            wait(min(args.backoff * 2 ** attempt, 5))
                            if stopping():
                                break
                else:
                    emit('validated', row=row_number, bytes=len(payload.encode('utf-8')))
                if args.rate:
                    next_due = time.monotonic() + 1 / args.rate
    except KeyboardInterrupt:
        stop.set()
    except Exception as error:
        fatal = type(error).__name__
        emit('fatal', error_type=fatal)
    finally:
        stats['interrupted'] = stopping()
        if producer is not None:
            try:
                stats['pending'] = producer.flush(args.delivery_timeout + 2)
            except Exception as error:
                fatal = type(error).__name__
        elapsed = time.monotonic() - started
        stats.update(duration_seconds=elapsed,
                     confirmed_per_second=stats['confirmed'] / elapsed if elapsed else 0,
                     requested_rate=args.rate, fatal_error=fatal)
        stats['status'] = ('failed' if fatal or stats['delivery_errors'] or stats['enqueue_errors'] or stats['pending']
                           else 'interrupted' if stats['interrupted'] else 'completed_with_rejections' if stats['rejected'] else 'completed')
        if args.stats:
            path = Path(args.stats)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(stats, indent=2), encoding='utf-8')
        emit('summary', **stats)
    return stats


def main(argv=None):
    p = parser()
    args = p.parse_args(argv)
    if (not math.isfinite(args.rate) or args.rate < 0 or args.limit < 0 or args.retries < 0
            or not math.isfinite(args.backoff) or args.backoff <= 0
            or not math.isfinite(args.delivery_timeout) or args.delivery_timeout < 1):
        p.error('rate/limit/retries nonnegative; backoff positive; delivery-timeout >= 1; numbers finite')
    stop = threading.Event()
    previous = {}
    for name in (signal.SIGINT, signal.SIGTERM):
        previous[name] = signal.signal(name, lambda *_: stop.set())
    try:
        stats = run(args, stop=stop)
    finally:
        for name, handler in previous.items():
            signal.signal(name, handler)
    return 1 if stats['status'] == 'failed' else 130 if stats['interrupted'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
