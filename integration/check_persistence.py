"""Read-only persistence snapshot across a stop/start of this isolated stack."""
import argparse,json,uuid,urllib.request
from pathlib import Path
from confluent_kafka import Consumer,TopicPartition
from integration.common import identifier,write_json

def get(url):
    with urllib.request.urlopen(url,timeout=30) as response:return json.load(response)
def main():
    p=argparse.ArgumentParser();p.add_argument("--run-id",required=True);p.add_argument("--output",required=True);p.add_argument("--compare");a=p.parse_args();identifier(a.run_id)
    if Path(a.output).exists():raise FileExistsError("Preserve previous persistence evidence")
    dashboard=get("http://127.0.0.1:18501/api/metrics")
    dashboard["countries"]=sorted(dashboard["countries"],key=lambda row:row[0])
    summary=get("http://127.0.0.1:19870/webhdfs/v1/week7/"+a.run_id+"?op=GETCONTENTSUMMARY&user.name=root")["ContentSummary"]
    consumer=Consumer({"bootstrap.servers":"127.0.0.1:39092","group.id":"week7-persistence-"+uuid.uuid4().hex,"enable.auto.commit":False})
    try:
        offsets={}
        for topic in ("supply_chain_events","supply_chain_week6_week7_transport"):
            consumer.list_topics(topic=topic,timeout=20)
            offsets[topic]=list(consumer.get_watermark_offsets(TopicPartition(topic,0),timeout=20))
    finally:consumer.close()
    state=dict(dashboard=dashboard,hdfs={k:summary[k] for k in ("directoryCount","fileCount","length")},kafka_offsets=offsets)
    if a.compare and state!=json.loads(Path(a.compare).read_text(encoding="utf-8")):raise AssertionError("Durable state changed across stack restart")
    write_json(a.output,state);print("PASS persistence snapshot"+(" matches before restart" if a.compare else " recorded"))
if __name__=="__main__":main()
