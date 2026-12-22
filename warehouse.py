"""Durable event landing, a transactional serving index and local Delta tables."""
import hashlib
import json
import math
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "Data"
GOLD = ("dim_location", "dim_passenger", "dim_driver", "dim_payment", "dim_vehicle", "dim_booking", "fact")
FIELDS = {
    "STRING": "ride_id confirmation_number passenger_id driver_id vehicle_id pickup_location_id dropoff_location_id passenger_name passenger_email passenger_phone driver_name driver_phone driver_license vehicle_model vehicle_color license_plate pickup_address dropoff_address pickup_timestamp dropoff_timestamp",
    "BIGINT": "vehicle_type_id vehicle_make_id payment_method_id ride_status_id pickup_city_id dropoff_city_id cancellation_reason_id duration_minutes",
    "DOUBLE": "driver_rating pickup_latitude pickup_longitude dropoff_latitude dropoff_longitude distance_miles base_fare distance_fare time_fare surge_multiplier subtotal tip_amount total_fare rating",
    "TIMESTAMP": "booking_timestamp"
}
SCHEMA = {k:t for t,fields in FIELDS.items() for k in fields.split()}
EXTRAS = {
    "STRING": "source event_key pickup_city state region city_updated_at cancellation_reason payment_method ride_status vehicle_make vehicle_type description quality_note",
    "DOUBLE": "base_rate per_mile per_minute",
    "BIGINT": "is_card requires_auth is_completed"
}
COLUMNS = SCHEMA | {k:t for t,fields in EXTRAS.items() for k in fields.split()}
SQL_TYPES = {"BIGINT":"INTEGER", "DOUBLE":"REAL", "TIMESTAMP":"TEXT", "STRING":"TEXT"}


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="microseconds")


def read(name):
    return json.loads((DATA / (name + ".json")).read_text(encoding="utf-8-sig"))


def land(home, filename, payload):
    folder = home / "inbox"
    folder.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=folder, prefix="_", delete=False) as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, folder / filename)


@contextmanager
def session(home):
    db = sqlite3.connect(home / "rides.db", timeout=30)
    db.row_factory = sqlite3.Row
    try:
        with db:
            yield db
    finally:
        db.close()


def update_locations(db, cities):
    for row in cities:
        city_id = row["city_id"]
        if row["city"] == "Los Angelas":
            row["city"] = "Los Angeles"
        current = db.execute("SELECT * FROM dim_location WHERE pickup_city_id=? AND __END_AT IS NULL",
                             (city_id,)).fetchone()
        attributes = row["city"], row["state"], row["region"]
        if current and tuple(current)[1:4] == attributes:
            row["updated_at"] = current["__START_AT"]
            continue
        start = row.get("updated_at") or (now() if current else "1970-01-01T00:00:00.000000")
        stamp = datetime.fromisoformat(start)
        if stamp.tzinfo:
            stamp = stamp.astimezone(timezone.utc).replace(tzinfo=None)
        start = stamp.isoformat(timespec="microseconds")
        if current and start <= current["__START_AT"]:
            raise ValueError("City changes need a newer updated_at")
        db.execute("UPDATE dim_location SET __END_AT=? WHERE pickup_city_id=? AND __END_AT IS NULL",
                   (start, city_id))
        db.execute("INSERT INTO dim_location VALUES(?,?,?,?,?,?,NULL)", (city_id, *attributes, start, start))
        row["updated_at"] = start


def prepare(home, *, staged=False):
    home.mkdir(parents=True, exist_ok=True)
    files = [x["file"] for x in json.loads((ROOT / "files_array.json").read_text())]
    if staged:
        lookups = json.loads((home/"lookups.json").read_text(encoding="utf8"))
        result = json.loads((home/"ingestion.json").read_text())
        if not (home/"inbox"/result["filename"]).is_file():
            raise RuntimeError("Prefect batch is missing")
    else:
        lookups = {name:read(name) for name in files if name.startswith("map_")}
    with session(home) as db:
        db.execute("PRAGMA journal_mode=WAL")
        definition = ", ".join(k+" "+SQL_TYPES[t] for k,t in COLUMNS.items())
        db.execute(f"CREATE TABLE IF NOT EXISTS silver_obt ({definition}, PRIMARY KEY(ride_id))")
        db.execute("CREATE VIEW IF NOT EXISTS stg_rides AS SELECT "+",".join(SCHEMA)+" FROM silver_obt")
        db.executescript((ROOT / "model.sql").read_text())
        update_locations(db, lookups["map_cities"])
        for name, records in lookups.items():
            keys = [next(iter(r.values())) for r in records]
            if len(keys) != len(set(keys)):
                raise ValueError(f"Duplicate lookup key in {name}")
    if staged:
        return lookups
    payload = "".join(json.dumps(x, separators=(",",":"))+"\n" for x in read("bulk_rides")).encode()
    filename = "bulk-"+hashlib.sha256(payload).hexdigest()[:16]+".json"
    if not (home/"inbox"/filename).exists():
        land(home, filename, payload)
    return lookups


def validate(row, city_ids):
    for key in SCHEMA:
        val = row.get(key)
        if key != "rating" and (val is None or val == ""):
            return "Missing or invalid " + key
        if isinstance(val, float) and not math.isfinite(val):
            return "Non-finite " + key
    for key in ("vehicle_make", "vehicle_type", "ride_status", "payment_method", "pickup_city", "reason_key"):
        if row.get(key) is None:
            return "Unknown " + key
    if row["dropoff_city_id"] not in city_ids:
        return "Unknown dropoff city"
    if min(row[k] for k in ("distance_miles","duration_minutes","base_fare","distance_fare","time_fare",
                            "subtotal","tip_amount","total_fare")) < 0:
        return "Negative measure"
    if abs(row["total_fare"] - row["subtotal"] - row["tip_amount"]) > .011:
        return "Fare mismatch"
    return None


def commit(home, batch_id, rows, city_ids):
    with session(home) as db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM batches WHERE batch_id=?", (batch_id,)).fetchone():
            return
        rejected = 0
        for row in rows:
            filename = row["filename"]
            raw = row["raw_json"]
            key = hashlib.sha256((filename+"\n"+raw).encode()).hexdigest()
            source = "bulk" if filename.startswith("bulk-") else "live"
            error = validate(row, city_ids)
            db.execute("INSERT OR IGNORE INTO bronze VALUES(?,?,?,?,?)", (key, source, filename, raw, error))
            if error:
                rejected += 1
                continue
            row.update(source=source, event_key=key, quality_note=None)
            if (row["ride_status_id"] == 1) != (row["cancellation_reason_id"] == 4):
                row["quality_note"] = "Status and cancellation reason disagree"
            previous = db.execute("SELECT booking_timestamp,source,event_key FROM silver_obt WHERE ride_id=?",
                                  (row["ride_id"],)).fetchone()
            if previous and tuple(previous) >= (row["booking_timestamp"], source, key):
                continue
            db.execute("INSERT OR REPLACE INTO silver_obt VALUES("+",".join("?" for _ in COLUMNS)+")",
                       [row[k] for k in COLUMNS])
        db.execute("INSERT INTO batches VALUES(?,?,?,?)", (batch_id,now(),len(rows),rejected))


def publish(home, maps=None):
    import pyarrow as pa
    from deltalake import write_deltalake
    def save(layer, name, table):
        path = home / "delta" / layer / name
        write_deltalake(str(path), table, mode="overwrite", schema_mode="overwrite")

    if maps:
        for name, records in maps.items():
            save("bronze", name, pa.Table.from_pylist(records))
    with session(home) as db:
        version = db.execute("SELECT MAX(batch_id) FROM batches").fetchone()[0]
        marker = home / "published"
        if version is None:
            save("gold","dim_location",pa.Table.from_pylist([dict(r) for r in db.execute("SELECT * FROM dim_location")]))
            return
        if marker.exists() and marker.read_text() == str(version):
            if maps:
                save("gold","dim_location",pa.Table.from_pylist([dict(r) for r in db.execute("SELECT * FROM dim_location")]))
            return
        for layer, names in [("bronze", ("bronze",)), ("silver", ("stg_rides","silver_obt")), ("gold", GOLD)]:
            for name in names:
                rows = [dict(r) for r in db.execute("SELECT * FROM "+name)]
                if not rows:
                    continue
                table = pa.Table.from_pylist(rows)
                for i, field in enumerate(table.schema):
                    if pa.types.is_null(field.type):
                        typ = {"rating":pa.float64()}.get(field.name, pa.string())
                        table = table.set_column(i, field.name, pa.nulls(len(rows), type=typ))
                save(layer, "events" if name=="bronze" else name, table)
        pending = home / "published.tmp"
        pending.write_text(str(version))
        os.replace(pending, marker)
