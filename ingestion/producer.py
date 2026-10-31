"""Replay clean CSV events into Kafka. Run from repository root."""
import argparse
import csv
import json
import time
from datetime import datetime, timezone


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--input', default='ingestion/data/processed/events.csv')
    p.add_argument('--broker', default='localhost:9092')
    p.add_argument('--topic', default='supply_chain_events')
    p.add_argument('--rate', type=float, default=5, help='events per second; 0 = unlimited')
    p.add_argument('--limit', type=int, default=100)
    p.add_argument('--dry-run', action='store_true')
    args=p.parse_args()
    if args.rate < 0 or args.limit < 0: p.error('rate and limit must be >= 0')
    if not args.dry_run:
        from confluent_kafka import Producer
    producer = None if args.dry_run else Producer({'bootstrap.servers':args.broker, 'client.id':'dataco-replay', 'acks':'all', 'enable.idempotence':True})
    errors=[]; sent=0
    def callback(err,msg):
        if err: errors.append(str(err));print('DELIVERY ERROR:', err)
    with open(args.input, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            if sent >= args.limit: break
            for col in ('actual_shipping_days','scheduled_shipping_days','delay_days','delay_hours'):
                row[col] = float(row[col]) if row[col] else None
            row['late_delivery_risk'] = int(row['late_delivery_risk'])
            row['ingestion_time'] = datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
            payload=json.dumps(row,ensure_ascii=False,allow_nan=False)
            if args.dry_run:
                if sent < 3: print(payload)
            else:
                while True:
                    try:
                        producer.produce(args.topic, key=row['event_id'].encode(), value=payload.encode(), on_delivery=callback)
                        break
                    except BufferError:
                        producer.poll(1)
                producer.poll(0)
            sent+=1
            if args.rate: time.sleep(1/args.rate)
    if producer:
        remaining=producer.flush(30)
        if remaining or errors: raise SystemExit(f'Failed deliveries={len(errors)} pending={remaining}')
    print(f'COMPLETED records={sent} topic={args.topic} dry_run={args.dry_run}')

if __name__=='__main__': main()
