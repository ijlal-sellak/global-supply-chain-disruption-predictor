"""Real 10/100/1000 DataCo replay, Structured Streaming checkpoints, duplicate and invalid-message checks."""
import argparse
import json
import os
import subprocess
import time
import uuid
from pathlib import Path
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.validate_events import records
from ingestion.producer import parser as producer_parser,run as produce
from ingestion.contract import validate_event
from integration.common import identifier, write_json, connection

BROKER="127.0.0.1:39092"
TOPIC="supply_chain_events"
COMPOSE=["docker","--context","desktop-linux","compose","--env-file",".env.week7","-f","infra/week7/compose.yml"]

def run_command(command,path,timeout=900):
    path=Path(path)
    if path.exists():path=path.with_name(path.stem+"_retry_"+str(time.time_ns())+path.suffix)
    with path.open("w",encoding="utf-8") as log:
        completed=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT,timeout=timeout)
    if completed.returncode:raise RuntimeError("Command failed, see "+str(path))

def read_exact(start,expected):
    c=Consumer({"bootstrap.servers":BROKER,"group.id":"week7-check-"+uuid.uuid4().hex,"enable.auto.commit":False})
    received=[];deadline=time.monotonic()+60
    try:
        c.assign([TopicPartition(TOPIC,0,start)])
        while len(received)<len(expected) and time.monotonic()<deadline:
            m=c.poll(.2)
            if m is None:continue
            if m.error():raise RuntimeError(str(m.error()))
            event=json.loads(m.value());validate_event(event)
            if m.key().decode()!=event["event_id"]:raise AssertionError("Kafka key mismatch")
            received.append(event["event_id"])
        _,end=c.get_watermark_offsets(TopicPartition(TOPIC,0),timeout=10)
        if len(received)!=len(expected) or set(received)!=set(expected) or len(set(received))!=len(received):raise AssertionError("Kafka IDs/count mismatch")
        return dict(consumed=len(received),unique=len(set(received)),offset_before=start,offset_after=start+len(received),high_watermark=end,missing=0,duplicates=0)
    finally:c.close()

def database_snapshot(run_id):
    conn=connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT event_id FROM week7_events WHERE first_run=%s ORDER BY event_id",(run_id,));ids=[r[0] for r in c.fetchall()]
            c.execute("SELECT result FROM week7_batches WHERE run_id=%s ORDER BY batch_id",(run_id,));batches=[r[0] for r in c.fetchall()]
            c.execute("SELECT COUNT(*) FROM prediction_events p JOIN week7_events e USING(event_id) WHERE e.first_run=%s",(run_id,));predictions=c.fetchone()[0]
        return dict(ids=ids,batches=batches,predictions=predictions)
    finally:conn.close()

def main():
    p=argparse.ArgumentParser();p.add_argument("--model-manifest",required=True);p.add_argument("--resume",action="store_true");p.add_argument("--run-id",default="accept-"+uuid.uuid4().hex[:10]);a=p.parse_args();identifier(a.run_id)
    manifest=json.loads(Path(a.model_manifest).read_text())
    if not Path(manifest["model_path"]).exists():raise FileNotFoundError("Complete model missing")
    password=dict(line.split("=",1) for line in Path(".env.week7").read_text().splitlines() if "=" in line)["WEEK7_DB_PASSWORD"]
    os.environ.update(POSTGRES_HOST="127.0.0.1",POSTGRES_PORT="15432",POSTGRES_DB="supply_chain_db",POSTGRES_USER="supply_user",POSTGRES_PASSWORD=password)
    output=Path("docs/week7/evidence")/a.run_id
    if output.exists() and not a.resume:raise FileExistsError("Use --resume with the same run ID, or choose a new run")
    if a.resume and not output.exists():raise FileNotFoundError("No existing run to resume")
    output.mkdir(parents=True,exist_ok=a.resume);tmp=Path("tmp/week7")/a.run_id;tmp.mkdir(exist_ok=a.resume)
    config=dict(run_id=a.run_id,model_manifest=a.model_manifest,model_version=manifest["version"],model_path=manifest["model_path"])
    if a.resume:
        if json.loads((output/"configuration.json").read_text())!=config:raise ValueError("Resume configuration mismatch")
    else:write_json(output/"configuration.json",config)
    admin=AdminClient({"bootstrap.servers":BROKER})
    metadata=admin.list_topics(timeout=15)
    if TOPIC not in metadata.topics:
        admin.create_topics([NewTopic(TOPIC,1,1)])[TOPIC].result(30)
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        t=admin.list_topics(TOPIC,timeout=5).topics.get(TOPIC)
        if t and not t.error and t.partitions and all(x.leader>=0 for x in t.partitions.values()):break
        time.sleep(.5)
    check=Consumer({"bootstrap.servers":BROKER,"group.id":"week7-preflight-"+uuid.uuid4().hex})
    try:
        check.list_topics(topic=TOPIC,timeout=20)
        low,high=check.get_watermark_offsets(TopicPartition(TOPIC,0),timeout=20)
    finally:check.close()
    if high and not a.resume:raise RuntimeError("Acceptance requires an empty isolated week7 topic; do not delete existing data. Use a separate project for another complete acceptance.")
    events=[]
    for _,event,reason in records("ingestion/data/processed/events.csv"):
        if reason:raise ValueError(reason)
        events.append(event)
        if len(events)==1110:break
    if len(events)!=1110:raise ValueError("Not enough real DataCo events")
    results=json.loads((output/"replay_results.json").read_text()) if (output/"replay_results.json").exists() else [];position=0;offset=0;expected=[]
    pipeline=["powershell","-NoProfile","-ExecutionPolicy","Bypass","-File","scripts/run_pipeline.ps1","-RunId",a.run_id,"-ModelManifest",a.model_manifest]
    for n in [10,100,1000]:
        batch=events[position:position+n];position+=n
        ids=[e["event_id"] for e in batch]
        if any(r["volume"]==n for r in results):
            expected+=ids;offset+=n;continue
        source=tmp/("events_"+str(n)+".jsonl")
        source.write_text("\n".join(json.dumps(e,ensure_ascii=False) for e in batch)+"\n",encoding="utf-8")
        args=producer_parser().parse_args(["--input",str(source),"--bootstrap-servers",BROKER,"--topic",TOPIC,"--max-events",str(n),"--rate","0","--profile","throughput","--quiet","--deduplicate","--run-id",a.run_id,"--stats",str(output/("producer_"+str(n)+".json"))])
        stats_path=output/("producer_"+str(n)+".json")
        if stats_path.exists():stats=json.loads(stats_path.read_text())
        else:
            if high!=offset:raise RuntimeError("Ambiguous prior publication; preserve data and inspect offsets before retry")
            stats=produce(args)
            high+=n
        if stats["confirmed"]!=n or stats["status"]!="completed":raise AssertionError("Producer did not confirm entire batch")
        ids=[e["event_id"] for e in batch];received=read_exact(offset,ids);offset=received["offset_after"]
        run_command(pipeline,output/("spark_"+str(n)+("_resume_"+str(time.time_ns()) if a.resume else "")+".txt"))
        expected+=ids;snapshot=database_snapshot(a.run_id)
        if set(snapshot["ids"])!=set(expected) or snapshot["predictions"]!=len(expected):raise AssertionError("Streaming/DB IDs or prediction count mismatch")
        results.append(dict(volume=n,producer=stats,kafka=received,persisted_cumulative=len(snapshot["ids"])))
        write_json(output/"replay_results.json",results)
    before=database_snapshot(a.run_id)
    run_command(pipeline,output/"checkpoint_restart_no_new_data.txt")
    after=database_snapshot(a.run_id)
    if before!=after:raise AssertionError("Restart without new Kafka data changed durable results")
    # Reproduce duplicate business messages deliberately, plus explicit invalid test payloads.
    producer=Producer({"bootstrap.servers":BROKER,"acks":"all","enable.idempotence":True})
    errors=[];confirmed=[]
    def ack(error,message):
        (errors if error else confirmed).append(str(error) if error else message.offset())
    injection_path=output/"injections.json"
    if not injection_path.exists():
        for event in events[:10]:producer.produce(TOPIC,key=event["event_id"],value=json.dumps(event),on_delivery=ack)
        invalid=["{bad",json.dumps({"order_id":"invalid-test"})]
        for value in invalid:producer.produce(TOPIC,key="invalid-test",value=value,on_delivery=ack)
        if producer.flush(30) or errors or len(confirmed)!=12:raise AssertionError("Duplicate/invalid test publications failed")
        write_json(injection_path,dict(confirmed=len(confirmed),offsets=confirmed))
    run_command(pipeline,output/"duplicate_and_invalid_streaming.txt")
    final=database_snapshot(a.run_id)
    if final["ids"]!=before["ids"] or final["predictions"]!=1110:raise AssertionError("Replayed duplicates changed durable predictions")
    if sum(b["duplicates"] for b in final["batches"])!=10 or sum(b["invalid"] for b in final["batches"])!=2:raise AssertionError("Quarantine counts mismatch")
    submit=COMPOSE+["exec","-T","spark-client","/opt/spark/bin/spark-submit","--master","spark://spark-master:7077","--driver-memory","768m","--executor-memory","768m","--total-executor-cores","1","--conf","spark.driver.host=spark-client","--conf","spark.driver.bindAddress=0.0.0.0","integration/sql_analysis.py","--run-id",a.run_id,"--output",str(output/"hdfs_sql.json").replace("\\","/")]
    run_command(submit,output/"hdfs_sql.txt")
    progress=[json.loads(path.read_text()) for path in output.glob("progress_*.json")]
    if len(progress)<5 or any(not x["isStreaming"] for x in progress):raise AssertionError("Missing real streaming progress proofs")
    query_ids={x["query_id"] for x in progress}
    if len(query_ids)!=1:raise AssertionError("Restart did not retain checkpoint query identity")
    input_rows=sum(p["numInputRows"] for x in progress for p in x["progress"])
    if input_rows!=1122:raise AssertionError("Streaming progress input count mismatch")
    write_json(output/"checkpoint_verification.json",dict(status="passed",query_id=next(iter(query_ids)),process_executions=len(progress),input_rows=input_rows))
    import urllib.request
    with urllib.request.urlopen("http://127.0.0.1:18501/api/metrics",timeout=10) as r:dashboard=json.load(r)
    if dashboard["total"]!=1110:raise AssertionError("Dashboard count mismatch")
    write_json(output/"final_acceptance.json",dict(status="passed",run_id=a.run_id,real_source="ingestion/data/processed/events.csv",valid_real_events=1110,duplicates_injected=10,invalid_test_payloads=2,checkpoint_restart_unchanged=True,snapshot=final,dashboard=dashboard,model_version=manifest["version"]))
    print("PASS full pipeline",a.run_id)

if __name__=="__main__":main()
