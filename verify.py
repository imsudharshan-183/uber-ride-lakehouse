"""Read-only end-to-end verification of local service and lake storage."""
import csv
import io
import json
import time
from urllib.request import ProxyHandler, build_opener

from deltalake import DeltaTable
from stream import HOME
from warehouse import GOLD, session, read
from kafka import KafkaConsumer, TopicPartition
from transport import GROUP, TOPIC, SERVER

local = build_opener(ProxyHandler({}))


def get(path):
    with local.open("http://127.0.0.1:8765/"+path,timeout=10) as response:
        return response.read()


def verify():
    for _ in range(90):
        report = json.loads(get("api/dashboard"))
        batches = report["batches"]
        if (report["engine"]=="Live" and batches and batches[0]["batch_id"]==report["published"]
                and (HOME/"checkpoint"/"commits"/str(report["published"])).exists()):
            break
        time.sleep(2)
    else:
        raise RuntimeError("Stream did not become ready. Check server.log.")
    historical = read("bulk_rides")
    summary = json.loads(get("api/dashboard?source=bulk"))["summary"]
    assert summary["total"] == len(historical)
    assert summary["completed"] == sum(r["ride_status_id"]==1 for r in historical)
    assert round(summary["revenue"]*100) == sum(round(r["total_fare"]*100) for r in historical if r["ride_status_id"]==1)
    with session(HOME) as db:
        for layer, name, sql in [("bronze","events","bronze"),("silver","stg_rides","stg_rides"),
                                  ("silver","silver_obt","silver_obt")]+[("gold",x,x) for x in GOLD]:
            table = DeltaTable(str(HOME/"delta"/layer/name))
            count = db.execute("SELECT COUNT(*) FROM "+sql).fetchone()[0]
            assert table.count()==count, (name, table.count(), count)
            print(f"{layer}/{name}   {count:,}")
        expected = {row[0] for row in db.execute("SELECT ride_id FROM analytics")}
        facts = DeltaTable(str(HOME/"delta"/"gold"/"fact"))
        actual = facts.to_pyarrow_table(columns=["ride_id"], engine="datafusion").column(0).to_pylist()
        assert len(actual)==len(expected) and set(actual)==expected
        assert len(expected)==report["summary"]["total"]
        for name in ("dim_driver","dim_passenger","dim_vehicle","dim_payment"):
            key = "payment_method_id" if name == "dim_payment" else name[4:] + "_id"
            assert db.execute(f"SELECT COUNT(*) FROM fact JOIN {name} USING({key})").fetchone()[0] == len(expected)
        live = db.execute("SELECT ride_id FROM silver_obt WHERE source='live'").fetchall()
        for row in live[:10]:
            assert json.loads(get("api/rides/"+row[0]))["state"]=="Published"
    export = csv.DictReader(io.StringIO(get("rides.csv").decode()))
    assert sum(1 for row in export)==len(actual)
    flow = report["ingestion"]
    with local.open("http://127.0.0.1:4200/api/flow_runs/"+flow["flow_id"],timeout=5) as response:
        run = json.load(response)
    assert run["state_type"]=="COMPLETED" and flow["rows"]==len(historical)
    assert flow["scheduler"]=="Running" and flow["maps"]==6
    print("Prefect flow",run["name"],run["state_type"])
    k = report["kafka"]
    assert k["state"]=="Connected" and k["accepted"]==k["landed"]
    consumer = KafkaConsumer(bootstrap_servers=SERVER,group_id=GROUP,enable_auto_commit=False)
    try:
        tp = TopicPartition(TOPIC,0)
        end = consumer.end_offsets([tp])[tp]
        offset = consumer.committed(tp) or 0
        assert offset==end,(offset,end)
        print(f"Kafka {TOPIC} - committed {offset}, end {end}, lag {end-offset}")
    finally:
        consumer.close()
    with session(HOME) as db:
        assert db.execute("SELECT COUNT(*) FROM kafka_receipts JOIN fact USING(ride_id)").fetchone()[0]==k["landed"]
    print(f"Verified {len(historical):,} historical and {len(live):,} live rides, joins, receipts and CSV export.")


if __name__=="__main__":
    verify()
