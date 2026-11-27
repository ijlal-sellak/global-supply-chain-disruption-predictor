"""Technical latency summaries; no historical event timestamps are used."""
import math


def quantile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    low = math.floor(position)
    high = math.ceil(position)
    return values[low] + (values[high] - values[low]) * (position - low)


def summarize(values):
    return dict(count=len(values), mean_ms=sum(values) / len(values) if values else None,
                p50_ms=quantile(values, .5), p95_ms=quantile(values, .95), p99_ms=quantile(values, .99))


def producer_config(args):
    config = {'bootstrap.servers': args.broker, 'client.id': 'dataco-replay-week4',
              'acks': 'all', 'enable.idempotence': True,
              'delivery.timeout.ms': int(args.delivery_timeout * 1000),
              'request.timeout.ms': min(10000, int(args.delivery_timeout * 1000)),
              'retry.backoff.ms': max(1, int(args.backoff * 1000)),
              'retry.backoff.max.ms': max(1000, int(args.backoff * 1000)),
              'reconnect.backoff.ms': 100, 'reconnect.backoff.max.ms': 2000}
    profile = getattr(args, 'profile', 'baseline')
    if profile == 'reliability':
        config.update({'max.in.flight.requests.per.connection': 1, 'message.send.max.retries': 2147483647,
                       'linger.ms': 5})
    elif profile == 'throughput':
        config.update({'max.in.flight.requests.per.connection': 5, 'linger.ms': 20,
                       'batch.size': 131072, 'compression.type': 'lz4'})
    return config
