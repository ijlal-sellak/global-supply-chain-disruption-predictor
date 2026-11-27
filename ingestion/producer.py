"""Replay prepared DataCo CSV with bounded retries and delivery evidence."""
import argparse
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
from ingestion.contract import InvalidEvent, validate_event
from ingestion.validate_events import EventValidator, records
from ingestion.metrics import producer_config, summarize
from ingestion.dlq import DeadLetterQueue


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
    p.add_argument('--deduplicate', action='store_true', help='reject repeated IDs within this run (legacy default preserves replay)')
    p.add_argument('--retries', type=int, default=5, help='local enqueue retries; network retries handled by librdkafka')
    p.add_argument('--backoff', type=float, default=0.2)
    p.add_argument('--delivery-timeout', type=float, default=30)
    p.add_argument('--rejects', default='tmp/member2/rejects.jsonl')
    p.add_argument('--stats', help='write final JSON statistics')
    p.add_argument('--stop-file', help='stop gracefully when this file exists; also supports SIGINT/SIGTERM')
    p.add_argument('--profile', choices=['baseline', 'reliability', 'throughput'], default='baseline')
    p.add_argument('--run-id', help='technical correlation in Kafka headers, never business JSON')
    p.add_argument('--quiet', action='store_true', help='omit per-record success logs')
    p.add_argument('--dlq-topic', help='optional isolated week6 DLQ')
    p.add_argument('--dlq-journal', default='tmp/member2/week6-dlq.jsonl')
    return p


def run(args, factory=None, stop=None):
    stop = stop or threading.Event()
    stats = dict(read=0, validated=0, rejected=0, enqueued=0, confirmed=0,
                 delivery_errors=0, enqueue_errors=0, retries=0, pending=0, interrupted=False,
                 dry_run=args.dry_run, topic=args.topic)
    started = time.monotonic()
    producer = None
    fatal = None
    validator = EventValidator() if args.deduplicate else None
    ack_latencies = []
    dlq = DeadLetterQueue(args.dlq_journal, args.dlq_topic, args.broker) if args.dlq_topic else None
    stats.update(run_id=args.run_id, profile=args.profile, kafka_errors=0, network_retries=0,
                 broker_connects=0, broker_disconnects=0)
    network_totals = {}

    def log(kind, **fields):
        if not args.quiet or kind not in ('delivered', 'validated'):
            emit(kind, run_id=args.run_id, **fields)

    def kafka_error(error):
        stats['kafka_errors'] += 1
        log('kafka_error', code=error.code())

    def statistics(raw):
        for name, broker in json.loads(raw).get('brokers', {}).items():
            current = {key: broker.get(key, 0) for key in ('txretries', 'connects', 'disconnects')}
            if current != network_totals.get(name):
                log('broker_connection_statistics', broker=name, state=broker.get('state'), **current)
            network_totals[name] = current
        for target, key in [('network_retries', 'txretries'), ('broker_connects', 'connects'), ('broker_disconnects', 'disconnects')]:
            stats[target] = sum(b[key] for b in network_totals.values())

    log('started', topic=args.topic, profile=args.profile, dry_run=args.dry_run)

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

    def delivered(error, message, sent=None):
        if error:
            stats['delivery_errors'] += 1
            log('delivery_failed', code=error.code())
        else:
            stats['confirmed'] += 1
            if sent is not None:
                ack_latencies.append((time.monotonic_ns() - sent) / 1e6)
            log('delivered', partition=message.partition(), offset=message.offset())

    try:
        if not args.dry_run:
            if factory is None:
                from confluent_kafka import Producer
                factory = Producer
            config = producer_config(args)
            if args.run_id:
                config.update({'error_cb': kafka_error, 'stats_cb': statistics, 'statistics.interval.ms': 100})
            producer = factory(config)
        next_due = time.monotonic()
        for row_number, event, reason in records(args.input, include_invalid=bool(dlq)):
            if stats['read'] >= args.limit or stopping():
                break
            stats['read'] += 1
            try:
                if reason:
                    raise InvalidEvent(reason)
                payload = validator.check(event) if validator else validate_event(event)
            except InvalidEvent as error:
                stats['rejected'] += 1
                rejected = {'row': row_number, 'reason': str(error)}
                destination = Path(args.rejects)
                destination.parent.mkdir(parents=True, exist_ok=True)
                with destination.open('a', encoding='utf-8') as rejected_file:
                    rejected_file.write(json.dumps(rejected) + '\n')
                if dlq:
                    dlq.reject(producer, event, str(error), args.topic, args.run_id, row_number)
                log('rejected', **rejected)
                continue
            stats['validated'] += 1
            if args.rate:
                wait(max(0, next_due - time.monotonic()))
            if stopping():
                break
            if producer is not None:
                for attempt in range(args.retries + 1):
                    try:
                        sent = time.monotonic_ns()
                        headers = {'headers': [('run_id', args.run_id.encode()),
                                               ('sent_ns', str(time.time_ns()).encode())]} if args.run_id else {}
                        producer.produce(args.topic, key=event['event_id'].encode('utf-8'),
                                         value=payload.encode('utf-8'),
                                         on_delivery=lambda e, m, sent=sent: delivered(e, m, sent), **headers)
                        stats['enqueued'] += 1
                        producer.poll(0)
                        break
                    except BufferError:
                        if attempt == args.retries:
                            stats['enqueue_errors'] += 1
                            emit('enqueue_failed', reason='queue_full')
                            break
                        stats['retries'] += 1
                        log('enqueue_retry', attempt=attempt + 1)
                        wait(min(args.backoff * 2 ** attempt, 5))
                        if stopping():
                            break
            else:
                log('validated', row=row_number, bytes=len(payload.encode('utf-8')))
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
        stats['ack_latency'] = summarize(ack_latencies)
        stats['dlq_confirmed'] = dlq.confirmed if dlq else 0
        stats['dlq_errors'] = dlq.errors if dlq else 0
        stats['dlq_durable_fallback'] = bool(dlq and dlq.confirmed < stats['rejected'])
        stats['status'] = ('failed' if fatal or stats['delivery_errors'] or stats['enqueue_errors'] or stats['pending']
                           or (not args.dry_run and stats['confirmed'] != stats['enqueued'])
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
