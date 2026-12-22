import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
from types import SimpleNamespace
from transport import deliver, setup

from deltalake import DeltaTable
from fastapi.testclient import TestClient

import api
import stream
from data import generate_uber_ride_confirmation, price
from warehouse import session, prepare, read, update_locations, land, GOLD


class LocalTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        prepare(self.home)

    def test_city_history_and_no_change(self):
        with session(self.home) as db:
            changed = dict(read("map_cities")[0], region="Updated", updated_at="2026-03-01")
            update_locations(db,[changed])
            update_locations(db,[changed])
            versions = db.execute("SELECT * FROM dim_location WHERE pickup_city_id=1 ORDER BY __START_AT").fetchall()
            self.assertEqual(len(versions),2)
            self.assertEqual(versions[0]["__END_AT"],versions[1]["__START_AT"])
            self.assertIsNone(versions[1]["__END_AT"])

    def test_rates(self):
        self.assertEqual(price(1,8.5,24)["total_fare"],25.78)
        self.assertEqual(price(5,10,20)["total_fare"],52.0)

    def test_api_validation_and_producer(self):
        bus = Mock()
        def send(ride):
            self.assertEqual(ride['ride_status_id'],2)
            self.assertEqual(ride['payment_method_id'],4)
            return {"ride_id":ride["ride_id"],"fare":0}
        bus.send.side_effect = send
        with patch.object(api,"HOME",self.home), patch.object(api.app.state,"bus",bus,create=True):
            client = TestClient(api.app)
            self.assertEqual(client.get("/").status_code,200)
            self.assertEqual(client.post("/book",json={"city":99}).status_code,422)
            self.assertEqual(client.post("/book",json={"miles":-1}).status_code,422)
            self.assertEqual(client.get("/api/dashboard?source=other").status_code,422)
            r = client.post("/book",json={"cancelled":True,"payment":4})
            self.assertEqual(r.status_code,202)
            self.assertEqual(r.json()["fare"],0)
            bus.send.assert_called_once()

    def test_kafka_redelivery(self):
        with session(self.home) as db:
            setup(db)
        ride = generate_uber_ride_confirmation()
        message = SimpleNamespace(key=ride["ride_id"].encode(),value=json.dumps(ride).encode(),
                                  partition=0,offset=12)
        deliver(self.home,message)
        deliver(self.home,message)
        self.assertEqual(len(list((self.home/"inbox").glob("live-*.json"))),1)
        with session(self.home) as db:
            self.assertEqual(db.execute("SELECT COUNT(landed_at) FROM kafka_receipts").fetchone()[0],1)
        message.key = b"invalid"
        deliver(self.home,message)
        self.assertTrue((self.home/"inbox"/"bad-0-12.json").is_file())

    def test_stream_recovery(self):
        ride = generate_uber_ride_confirmation()
        ride["booking_timestamp"] = "2026-03-03T12:00:00"
        raw = json.dumps(ride).encode()
        land(self.home, "live-test.json",raw)
        land(self.home, "live-bad.json",b"invalid")
        spark,query = stream.start(self.home,once=True)
        try:
            self.assertTrue(query.awaitTermination(120))
            with session(self.home) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM analytics").fetchone()[0],2001)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0],1)
                self.assertEqual(db.execute("SELECT SUM(fare_cents) FROM analytics WHERE source='bulk'").fetchone()[0],16763589)
            land(self.home,"live-duplicate.json",raw)
            updated = dict(ride, booking_timestamp="2026-03-03T12:01:00", driver_name="Updated Driver")
            land(self.home,"live-update.json",json.dumps(updated).encode())
            _,again = stream.start(self.home,once=True)
            self.assertTrue(again.awaitTermination(120))
            with session(self.home) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM fact").fetchone()[0],2001)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM bronze").fetchone()[0],2004)
                self.assertEqual(db.execute("SELECT driver_name FROM dim_driver WHERE driver_id=?",
                                            (ride["driver_id"],)).fetchone()[0],"Updated Driver")
                self.assertEqual(db.execute("SELECT SUM(input_count) FROM batches").fetchone()[0],2004)
                for name in GOLD:
                    self.assertEqual(DeltaTable(str(self.home/"delta"/"gold"/name)).count(),
                                     db.execute("SELECT COUNT(*) FROM "+name).fetchone()[0])
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
