"""Read only HDFS output batches acknowledged by the durable pipeline ledger."""
import argparse
from functools import reduce
from pyspark.sql import SparkSession
from integration.common import identifier, connection, write_json


def main():
    p=argparse.ArgumentParser();p.add_argument("--run-id",required=True);p.add_argument("--output",required=True)
    a=p.parse_args();identifier(a.run_id)
    conn=connection()
    try:
        with conn.cursor() as c:
            c.execute("SELECT batch_id,result FROM week7_batches WHERE run_id=%s ORDER BY batch_id",(a.run_id,));batches=c.fetchall()
            c.execute("SELECT event_id FROM week7_events WHERE first_run=%s",(a.run_id,));expected={r[0] for r in c.fetchall()}
    finally:conn.close()
    paths=[r["hdfs_root"]+"/silver/batch_"+str(i) for i,r in batches if r["accepted"]]
    if not paths:raise ValueError("No committed HDFS data for this run")
    spark=SparkSession.builder.appName("Week7-HDFS-SQL-Provenance").config("spark.sql.shuffle.partitions","2").getOrCreate()
    try:
        data=reduce(lambda left,right:left.unionByName(right),[spark.read.parquet(path) for path in paths]);actual={r.event_id for r in data.select("event_id").collect()}
        count=data.count()
        if actual!=expected or count!=len(expected):raise AssertionError("HDFS IDs/count do not match committed ingestion IDs")
        bronze_paths=[r["hdfs_root"]+"/bronze/batch_"+str(i) for i,r in batches]
        bronze=spark.read.parquet(*bronze_paths)
        bronze_count=bronze.count()
        if bronze_count!=sum(r["received"] for _,r in batches):raise AssertionError("Bronze message count mismatch")
        if bronze.select("topic","partition","offset").distinct().count()!=bronze_count:raise AssertionError("Duplicate Kafka coordinates in HDFS")
        rejected_paths=[r["hdfs_root"]+"/quarantine/batch_"+str(i) for i,r in batches if r["rejected"]]
        quarantine_count=spark.read.parquet(*rejected_paths).count() if rejected_paths else 0
        if quarantine_count!=sum(r["rejected"] for _,r in batches):raise AssertionError("Quarantine count mismatch")
        data.createOrReplaceTempView("events")
        queries={"total":"SELECT COUNT(*) AS orders FROM events",
          "regions":"SELECT destination_region, COUNT(*) AS orders, AVG(late_delivery_risk) AS historical_late_rate FROM events GROUP BY destination_region ORDER BY orders DESC",
          "modes":"SELECT shipping_mode, COUNT(*) AS orders, AVG(delay_days) AS mean_delay_days FROM events GROUP BY shipping_mode",
          "daily":"SELECT to_date(event_time) AS day, COUNT(*) AS orders FROM events GROUP BY to_date(event_time) ORDER BY day",
          "delays":"SELECT MIN(delay_days) AS minimum, MAX(delay_days) AS maximum, AVG(delay_days) AS mean FROM events"}
        output=dict(status="passed",run_id=a.run_id,source_paths=paths,rows=count,ids_match=True,bronze_messages=bronze_count,quarantine_rows=quarantine_count,kafka_coordinates_unique=True,queries={k:dict(sql=q,rows=[r.asDict() for r in spark.sql(q).collect()]) for k,q in queries.items()})
        write_json(a.output,output);print("HDFS/Spark SQL provenance PASS:",count)
    finally:spark.stop()

if __name__=="__main__":main()
