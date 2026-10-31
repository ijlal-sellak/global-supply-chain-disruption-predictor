"""Read a sample of Kafka messages for end-to-end proof."""
import argparse, json, time
from confluent_kafka import Consumer
p=argparse.ArgumentParser();p.add_argument('--broker',default='localhost:9092');p.add_argument('--topic',default='supply_chain_events');p.add_argument('--count',type=int,default=10);p.add_argument('--timeout',type=int,default=20)
a=p.parse_args()
c=Consumer({'bootstrap.servers':a.broker,'group.id':f'member2-check-{int(time.time())}','auto.offset.reset':'earliest','enable.auto.commit':False})
c.subscribe([a.topic]); deadline=time.monotonic()+a.timeout; seen=0
try:
    while seen<a.count and time.monotonic()<deadline:
        msg=c.poll(1)
        if msg is None: continue
        if msg.error(): raise RuntimeError(msg.error())
        obj=json.loads(msg.value().decode());print(obj['event_id'],obj['event_time'],obj['delay_hours']);seen+=1
finally: c.close()
print('VERIFIED messages=',seen)
if seen<a.count: raise SystemExit('Insufficient events read; verify producer and Kafka')
