"""Real Kafka Structured Streaming, HDFS batch outputs, durable event IDs and transactional predictions."""
import argparse
import json
import time
from pathlib import Path
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from psycopg2.extras import Json, execute_values
from streaming.schema import EVENT_SCHEMA
from streaming.transformations import clean_events
from integration.common import identifier, connection, payload_reason, business_fingerprint, write_json


def process_batch(raw,batch_id,spark,args,model):
    raw.persist()
    try:
        return _process_batch(raw,batch_id,spark,args,model)
    finally:
        raw.unpersist()


def _process_batch(raw,batch_id,spark,args,model):
    started=time.perf_counter()
    # maxOffsetsPerTrigger bounds driver-side transaction payloads; this is not an unlimited collect.
    rows=raw.select(F.col("value").cast("string").alias("raw_json"),F.col("key").cast("string").alias("kafka_key"),"topic","partition","offset").collect()
    if not rows:return
    if len(rows)>args.max_offsets:raise RuntimeError("Microbatch exceeded configured bound")
    conn=connection()
    try:
        with conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock(%s)",(774207,))
                cursor.execute("SELECT result FROM week7_batches WHERE run_id=%s AND batch_id=%s",(args.run_id,batch_id))
                if cursor.fetchone():
                    print(json.dumps(dict(run_id=args.run_id,batch_id=batch_id,status="already_committed")),flush=True);return
                accepted=[];rejected=[];duplicates=0;seen={}
                for row in sorted(rows,key=lambda r:(r.partition,r.offset)):
                    reason=payload_reason(row.raw_json)
                    event=json.loads(row.raw_json) if reason is None else None
                    if event is not None and row.kafka_key!=event["event_id"]:reason="event_id: Kafka key mismatch"
                    fingerprint=None
                    if reason is None:
                        fingerprint=business_fingerprint(event)
                        previous=seen.get(event["event_id"])
                        if previous is None:
                            cursor.execute("SELECT fingerprint FROM week7_events WHERE event_id=%s",(event["event_id"],));found=cursor.fetchone()
                            previous=found[0] if found else None
                        if previous is not None:
                            reason="event_id: duplicate" if previous==fingerprint else "event_id: conflicting duplicate"
                            duplicates+=1
                        else:seen[event["event_id"]]=fingerprint
                    if reason:
                        # Safe reason and Kafka coordinates only; raw archive is separate controlled storage.
                        rejected.append((row.topic,int(row.partition),int(row.offset),reason))
                    else:accepted.append((event,fingerprint,row))
                base=args.hdfs_root.rstrip("/")+"/"+args.run_id
                # Deterministic per-batch paths: overwrite only this run/batch on retry before transaction commit.
                raw.write.mode("overwrite").parquet(base+"/bronze/batch_"+str(batch_id))
                if rejected:
                    spark.createDataFrame(rejected,"topic string, partition int, offset long, reason string").write.mode("overwrite").parquet(base+"/quarantine/batch_"+str(batch_id))
                if accepted:
                    data=spark.createDataFrame([(json.dumps(e),) for e,_,_ in accepted],["value"])
                    parsed=data.select(F.from_json("value",EVENT_SCHEMA).alias("data")).select("data.*")
                    clean=clean_events(parsed).cache()
                    try:
                        if clean.count()!=len(accepted):raise AssertionError("Spark cleaning dropped contract-valid records")
                        clean.write.mode("overwrite").partitionBy("event_date").parquet(base+"/silver/batch_"+str(batch_id))
                        for event,fp,row in accepted:
                            cursor.execute("INSERT INTO week7_events(event_id,order_id,event_time,payload,fingerprint,first_run,first_batch,source_topic,kafka_partition,kafka_offset) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                (event["event_id"],event["order_id"],event["event_time"],Json(event),fp,args.run_id,batch_id,row.topic,row.partition,row.offset))
                        if model is not None:
                            predicted=model.transform(clean).withColumn("risk_score",vector_to_array("probability")[1])
                            result=predicted.select("event_id","order_id","event_time","shipping_mode","destination_country","destination_region","market",F.col("prediction").cast("int").alias("predicted_late"),"risk_score").collect()
                            values=[tuple(r)+(args.model_version,args.topic) for r in result]
                            execute_values(cursor,"""INSERT INTO prediction_events(event_id,order_id,event_time,shipping_mode,destination_country,destination_region,market,predicted_late,risk_score,model_version,source_topic)
                             VALUES %s ON CONFLICT(event_id,model_version) DO UPDATE SET risk_score=EXCLUDED.risk_score,predicted_late=EXCLUDED.predicted_late,source_topic=EXCLUDED.source_topic""",values)
                    finally:clean.unpersist()
                metrics=dict(run_id=args.run_id,batch_id=batch_id,received=len(rows),accepted=len(accepted),rejected=len(rejected),duplicates=duplicates,
                    invalid=len(rejected)-duplicates,duration_seconds=time.perf_counter()-started,hdfs_root=base,
                    offsets={str(p):dict(min=min(r.offset for r in rows if r.partition==p),max=max(r.offset for r in rows if r.partition==p)) for p in {r.partition for r in rows}},
                    predictions=len(accepted) if model else 0)
                cursor.execute("INSERT INTO week7_batches(run_id,batch_id,result) VALUES(%s,%s,%s)",(args.run_id,batch_id,Json(metrics)))
        # The batch ledger commits only after HDFS writes and PostgreSQL events/predictions succeed.
        # External readers can see pre-commit HDFS files; this is not a distributed atomic transaction.
        print(json.dumps(metrics),flush=True)
        write_json(Path(args.evidence)/("batch_"+str(batch_id)+".json"),metrics)
    finally:conn.close()


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--broker",default="kafka:9092");p.add_argument("--topic",default="supply_chain_events")
    p.add_argument("--run-id",required=True);p.add_argument("--hdfs-root",default="hdfs://namenode:9000/week7")
    p.add_argument("--evidence",required=True);p.add_argument("--max-offsets",type=int,default=1000)
    p.add_argument("--model",required=True);p.add_argument("--model-version",required=True)
    p.add_argument("--available-now",action="store_true")
    a=p.parse_args();identifier(a.run_id);identifier(a.model_version)
    if not 1<=a.max_offsets<=1000:raise ValueError("max-offsets must be 1..1000 for bounded transaction writes")
    spark=SparkSession.builder.appName("Week7-Kafka-HDFS-Predictions").config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","2").config("spark.hadoop.dfs.replication","1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        conn=connection()
        try:
            with conn:
                with conn.cursor() as c:
                    c.execute(Path("integration/storage.sql").read_text())
                    config=dict(broker=a.broker,topic=a.topic,hdfs_root=a.hdfs_root,model=a.model,model_version=a.model_version)
                    c.execute("INSERT INTO week7_runs(run_id,configuration) VALUES(%s,%s) ON CONFLICT DO NOTHING",(a.run_id,Json(config)))
                    c.execute("SELECT configuration FROM week7_runs WHERE run_id=%s",(a.run_id,))
                    if c.fetchone()[0]!=config:raise ValueError("A checkpoint run must retain the same topic, paths and model")
        finally:conn.close()
        model=PipelineModel.load(a.model) if a.model else None
        raw=spark.readStream.format("kafka").option("kafka.bootstrap.servers",a.broker).option("subscribe",a.topic).option("startingOffsets","earliest").option("failOnDataLoss","true").option("maxOffsetsPerTrigger",a.max_offsets).load()
        assert raw.isStreaming
        checkpoint=a.hdfs_root.rstrip("/")+"/"+a.run_id+"/checkpoint"
        writer=raw.writeStream.foreachBatch(lambda d,i:process_batch(d,i,spark,a,model)).option("checkpointLocation",checkpoint)
        writer=writer.trigger(availableNow=True) if a.available_now else writer.trigger(processingTime="5 seconds")
        query=writer.start();query.awaitTermination()
        write_json(Path(a.evidence)/("progress_"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")+".json"),dict(isStreaming=raw.isStreaming,query_id=str(query.id),checkpoint=checkpoint,progress=query.recentProgress))
    finally:spark.stop()

if __name__=="__main__":main()
