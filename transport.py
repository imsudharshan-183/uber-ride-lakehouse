"""Kafka delivery and the durable handoff to Spark's checkpointed file source."""
import json
import threading
import traceback
from uuid import UUID

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError

from broker import SERVER, TOPIC
from warehouse import land, now, session

GROUP = "ride-lakehouse-v1"


def setup(db):
    db.execute("""CREATE TABLE IF NOT EXISTS kafka_receipts(
        ride_id TEXT PRIMARY KEY, partition_id INTEGER, kafka_offset INTEGER,
        accepted_at TEXT, landed_at TEXT, UNIQUE(partition_id,kafka_offset))""")


def record(home, key, partition, offset, landed):
    stamp = now()
    with session(home) as db:
        db.execute("""INSERT INTO kafka_receipts VALUES (?,?,?,?,?)
          ON CONFLICT(ride_id) DO UPDATE SET landed_at=COALESCE(excluded.landed_at,landed_at)""",
                   (key,partition,offset,stamp,stamp if landed else None))


def deliver(home, message):
    # Derive paths only from canonical UUIDs, never from a raw Kafka key.
    try:
        ride_id = str(UUID(message.key.decode("ascii")))
        row = json.loads(message.value)
        if not isinstance(row,dict) or row.get("ride_id") != ride_id:
            raise ValueError("Event key mismatch")
    except (ValueError, TypeError, AttributeError, UnicodeError):
        # Keep malformed broker data as one invalid record for the existing quarantine.
        name = f"bad-{message.partition}-{message.offset}.json"
        if not (home/"inbox"/name).exists():
            land(home,name,json.dumps({"malformed":(message.value or b"").hex()}).encode()+b"\n")
        return
    name = f"live-{ride_id}.json"
    if not (home/"inbox"/name).exists():
        land(home,name,json.dumps(row).encode()+b"\n")
    record(home,ride_id,message.partition,message.offset,True)


class RideBus:
    def __init__(self,home):
        self.home = home
        with session(home) as db:
            setup(db)
        admin = KafkaAdminClient(bootstrap_servers=SERVER)
        try:
            if TOPIC not in admin.list_topics():
                admin.create_topics([NewTopic(TOPIC,1,1)])
        finally:
            admin.close()
        self.producer = KafkaProducer(bootstrap_servers=SERVER,acks="all",enable_idempotence=True,
                                      max_block_ms=10000)
        self.stopping = threading.Event()
        self.state = "Starting"
        self.thread = threading.Thread(target=self.consume,daemon=True)
        self.thread.start()

    def send(self,ride):
        key = ride["ride_id"]
        metadata = self.producer.send(TOPIC,key=key.encode(),value=json.dumps(ride,allow_nan=False).encode()).get(15)
        record(self.home,key,metadata.partition,metadata.offset,False)
        return {"ride_id":key,"confirmation":ride["confirmation_number"],
                "fare":ride["total_fare"] if ride["ride_status_id"]==1 else 0,
                "state":"Queued","topic":TOPIC,"partition":metadata.partition,"offset":metadata.offset}

    def consume(self):
        while not self.stopping.is_set():
            consumer = None
            try:
                consumer = KafkaConsumer(TOPIC,bootstrap_servers=SERVER,group_id=GROUP,
                                         auto_offset_reset="earliest",enable_auto_commit=False)
                while not self.stopping.is_set():
                    batch = consumer.poll(timeout_ms=600,max_records=50)
                    if consumer.assignment():
                        self.state = "Connected"
                    for records in batch.values():
                        for message in records:
                            deliver(self.home,message)
                    if batch:
                        # Spark can recover from the file even if the broker expires the record.
                        consumer.commit()
            except Exception:
                self.state = "Retrying"
                traceback.print_exc()
                self.stopping.wait(3)
            finally:
                if consumer:
                    consumer.close(autocommit=False)

    def close(self):
        self.stopping.set()
        self.thread.join(8)
        self.producer.close(timeout=5)
