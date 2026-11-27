"""Isolated Kafka round-trip benchmark using the existing producer.run implementation."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import threading
import time
import uuid

from ingestion import producer
from ingestion.consumer_check import verify_message
from ingestion.metrics import summarize
from ingestion.validate_events import records


def ensure_topic(broker, topic):
    if not topic.startswith('supply_chain_week6_'):
        raise ValueError('Benchmark writes only to isolated supply_chain_week6_ topics')
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka import KafkaException, KafkaError
    admin = AdminClient({'bootstrap.servers': broker})
    future = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)],
                                 operation_timeout=15, request_timeout=20)[topic]
    try:
        future.result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        metadata = admin.list_topics(topic=topic, timeout=5).topics.get(topic)
        if metadata and not metadata.error and metadata.partitions and all(p.leader >= 0 for p in metadata.partitions.values()):
            return
        time.sleep(.1)
    raise TimeoutError('Created topic has no ready partition leader')


def consumer(broker, run_id):
    from confluent_kafka import Consumer
    return Consumer({'bootstrap.servers': broker, 'group.id': 'member2-week6-' + run_id,
                     'enable.auto.commit': False, 'auto.offset.reset': 'earliest',
                     'fetch.wait.max.ms': 50, 'socket.timeout.ms': 10000})


def run_benchmark(args, fault=None, before_produce=None):
    """fault(action) supports controlled, externally validated lifecycle experiments."""
    from confluent_kafka import TopicPartition
    validate_arguments(args)
    if Path(args.output).exists():
        raise FileExistsError('Refusing to overwrite benchmark evidence')
    ensure_topic(args.broker, args.topic)
    checker = consumer(args.broker, args.run_id)
    tp = TopicPartition(args.topic, 0)
    try:
        checker.list_topics(args.topic, timeout=20)
        low, start = checker.get_watermark_offsets(tp, timeout=20)
    finally:
        checker.close()
    expected = []
    for _, event, error in records(args.input):
        if len(expected) >= args.records:
            break
        if error:
            raise ValueError('Benchmark input must contain valid events')
        expected.append(event['event_id'])
    if len(expected) != args.records or len(set(expected)) != args.records:
        raise ValueError('Benchmark requires requested number of distinct valid IDs')
    received, latencies, offsets, errors = [], [], [], []
    ready, stop, production_done = threading.Event(), threading.Event(), threading.Event()
    state = {'high': None, 'last_position': start, 'lag_peak': 0, 'samples': [], 'consumer_errors': []}
    begin = time.monotonic()

    def consume():
        c = consumer(args.broker, args.run_id)
        try:
            c.assign([TopicPartition(args.topic, 0, start)])
            ready.set()
            pause_until = begin + args.consumer_delay
            while not stop.is_set():
                if time.monotonic() < pause_until:
                    stop.wait(.05)
                    continue
                message = c.poll(.1)
                if message is None:
                    if production_done.is_set() and len(received) >= args.records:
                        break
                    continue
                if message.error():
                    state['consumer_errors'].append(message.error().code())
                    continue
                now_ns = time.time_ns()
                headers = dict(message.headers() or [])
                if headers.get('run_id') != args.run_id.encode():
                    errors.append('unexpected_run_header')
                    continue
                try:
                    event = verify_message(message)
                    received.append(event['event_id'])
                    offsets.append(message.offset())
                    sent = int(headers['sent_ns'])
                    latency = (now_ns - sent) / 1e6
                    if latency < 0:
                        raise ValueError('clock_regression')
                    latencies.append(latency)
                    state['last_position'] = message.offset() + 1
                except (ValueError, KeyError, TypeError):
                    errors.append('schema_key_or_header')
        except Exception as error:
            errors.append(type(error).__name__)
        finally:
            c.close()

    monitor_stop = threading.Event()
    resources = []

    def monitor():
        import psutil
        process = psutil.Process(os.getpid())
        process.cpu_percent()
        c = consumer(args.broker, args.run_id + '-monitor')
        try:
            while not monitor_stop.is_set():
                resources.append((process.cpu_percent(), process.memory_info().rss / 1024 ** 2))
                try:
                    _, high = c.get_watermark_offsets(tp, timeout=1)
                    lag = max(0, high - state['last_position'])
                    state['lag_peak'] = max(state['lag_peak'], lag)
                    state['samples'].append({'seconds': time.monotonic() - begin, 'lag': lag})
                except Exception:
                    pass  # outage interval is missing, never fabricated as zero lag
                monitor_stop.wait(.25)
        finally:
            c.close()

    thread = threading.Thread(target=consume, daemon=True)
    monitoring = threading.Thread(target=monitor, daemon=True)
    thread.start()
    if not ready.wait(10):
        stop.set()
        raise TimeoutError('Consumer did not initialize')
    monitoring.start()
    failure_thread = None
    if before_produce:
        failure_thread = before_produce()
        failure_thread.start()
    if fault:
        failure_thread = threading.Thread(target=fault, daemon=True)
        failure_thread.start()
    argv = ['--input', args.input, '--topic', args.topic, '--broker', args.broker,
            '--max-events', str(args.records), '--rate', str(args.rate), '--profile', args.profile,
            '--run-id', args.run_id, '--quiet', '--deduplicate', '--delivery-timeout', str(args.delivery_timeout),
            '--rejects', 'tmp/member2/' + args.run_id + '-rejects.jsonl']
    try:
        stats = producer.run(producer.parser().parse_args(argv))
        production_done.set()
        thread.join(args.consume_timeout + args.consumer_delay)
    finally:
        stop.set()
        monitor_stop.set()
        thread.join(12)
        monitoring.join(12)
        if failure_thread:
            failure_thread.join(90)
    checker = consumer(args.broker, args.run_id + '-final')
    try:
        _, high = checker.get_watermark_offsets(tp, timeout=20)
    finally:
        checker.close()
    duration = time.monotonic() - begin
    missing = set(expected) - set(received)
    unexpected = set(received) - set(expected)
    duplicates = sum(count - 1 for count in Counter(received).values())
    offset_errors = offsets != list(range(start, high))
    passed = (stats['status'] == 'completed' and stats['confirmed'] == args.records
              and len(received) == args.records and not missing and not unexpected
              and not duplicates and not errors and not offset_errors and not thread.is_alive())
    result = dict(run_id=args.run_id, timestamp=datetime.now(timezone.utc).isoformat(),
                  profile=args.profile, volume=args.records, topic=args.topic, broker=args.broker,
                  status='passed' if passed else 'failed', submitted=stats['read'], acknowledged=stats['confirmed'],
                  consumed=len(received), rejected=stats['rejected'], duplicates=duplicates,
                  missing=len(missing), unexpected=len(unexpected), schema_errors=len(errors),
                  offset_errors=int(offset_errors), offsets_start=start, offsets_end=high,
                  duration_seconds=duration, throughput_per_second=len(received) / duration,
                  producer_throughput=stats['confirmed_per_second'], ack_latency=stats['ack_latency'],
                  end_to_end_latency=summarize(latencies), error_rate=(args.records - len(set(received))) / args.records,
                  delivery_rate=len(set(expected) & set(received)) / args.records,
                  enqueue_retries=stats['retries'], network_retries_sampled=stats['network_retries'],
                  lag_peak=state['lag_peak'], lag_final=high - state['last_position'], lag_samples=state['samples'],
                  cpu_process_mean_percent=sum(x[0] for x in resources) / len(resources) if resources else None,
                  rss_process_peak_mb=max((x[1] for x in resources), default=None),
                  consumer_errors=state['consumer_errors'], validation_errors=errors, producer=stats)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('x', encoding='utf-8') as handle:
        json.dump(result, handle, indent=2)
    print(json.dumps({k: result[k] for k in ('run_id', 'status', 'volume', 'acknowledged', 'consumed', 'throughput_per_second', 'lag_final')}), flush=True)
    return result


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', required=True)
    p.add_argument('--records', type=int, default=100)
    p.add_argument('--topic', default='supply_chain_week6_benchmark')
    p.add_argument('--bootstrap-server', '--bootstrap-servers', dest='broker', default='127.0.0.1:29092')
    p.add_argument('--rate', type=float, default=0)
    p.add_argument('--profile', choices=['baseline', 'reliability', 'throughput'], default='baseline')
    p.add_argument('--output', required=True)
    p.add_argument('--run-id', default=uuid.uuid4().hex)
    p.add_argument('--delivery-timeout', type=float, default=60)
    p.add_argument('--consume-timeout', type=float, default=30)
    p.add_argument('--consumer-delay', type=float, default=0)
    return p


def validate_arguments(args):
    if (args.records < 1 or any(not math.isfinite(v) for v in
            (args.rate, args.consumer_delay, args.delivery_timeout, args.consume_timeout))
            or args.rate < 0 or args.consumer_delay < 0 or args.delivery_timeout < 1 or args.consume_timeout <= 0):
        raise ValueError('records positive; rate/delay finite nonnegative; delivery-timeout >= 1; consume-timeout positive')


def main():
    p = parser()
    args = p.parse_args()
    try:
        validate_arguments(args)
    except ValueError as error:
        p.error(str(error))
    if Path(args.output).exists():
        p.error('output already exists; choose a new run/output')
    return int(run_benchmark(args)['status'] != 'passed')


if __name__ == '__main__':
    raise SystemExit(main())
