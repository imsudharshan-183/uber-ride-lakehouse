"""The Prefect flow runs in its own environment and owns the historical source."""
import hashlib
import json
import os
from pathlib import Path
import tempfile

from prefect import flow, task, get_run_logger
from prefect.runtime import flow_run

from broker import HOME, ROOT
from warehouse import SCHEMA, land, now, read

KEYS = {"map_cities":"city_id","map_cancellation_reasons":"cancellation_reason_id",
        "map_payment_methods":"payment_method_id","map_ride_statuses":"ride_status_id",
        "map_vehicle_makes":"vehicle_make_id","map_vehicle_types":"vehicle_type_id"}


def write_json(path, data):
    with tempfile.NamedTemporaryFile("w", encoding="utf8", dir=path.parent, delete=False) as tmp:
        json.dump(data, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)


@task(name="Read source manifest", retries=2, retry_delay_seconds=3)
def manifest():
    names = [x["file"] for x in json.loads((ROOT/"files_array.json").read_text())]
    if len(names)!=7 or set(names) != set(KEYS)|{"bulk_rides"}:
        raise ValueError("Expected bulk_rides and six distinct lookups")
    get_run_logger().info("Found %s", ", ".join(names))
    return names


@task(name="Validate six reference tables", retries=2, retry_delay_seconds=3)
def lookups(names):
    maps = {k: read(k) for k in names if k in KEYS}
    for name, rows in maps.items():
        ids = [r[KEYS[name]] for r in rows]
        if len(ids)!=len(set(ids)) or not ids or None in ids:
            raise ValueError(f"Bad keys in {name}")
        get_run_logger().info("%s · %s unique keys", name, len(ids))
    return maps


@task(name="Check ride IDs and 43 fields", retries=2, retry_delay_seconds=3)
def inspect_rides(names):
    rows = read(next(n for n in names if n=="bulk_rides"))
    if not rows or len({r["ride_id"] for r in rows})!=len(rows):
        raise ValueError("Expected a nonempty batch with unique ride IDs")
    if any(set(SCHEMA)-r.keys() for r in rows):
        raise ValueError("Missing ride fields")
    get_run_logger().info("Validated %d rides", len(rows))
    return rows


@task(name="Stage source files for Spark", retries=2, retry_delay_seconds=3)
def stage(rows, maps):
    HOME.mkdir(parents=True,exist_ok=True)
    payload = "".join(json.dumps(x,separators=(",",":"))+"\n" for x in rows).encode()
    digest = hashlib.sha256(payload).hexdigest()
    name = "bulk-"+digest[:16]+".json"
    path = HOME/"inbox"/name
    # Spark uses static reference joins. Changed maps take effect at the next app restart.
    write_json(HOME/"lookups.json",maps)
    fresh = not path.exists()
    if fresh:
        land(HOME,name,payload)
    get_run_logger().info("%s %s", "Landed" if fresh else "Already staged",name)
    return dict(filename=name, sha256=digest, rows=len(rows), maps=len(maps), new_file=fresh)


@task(name="Verify landed bytes and record run", retries=2, retry_delay_seconds=2)
def check(result):
    path = HOME/"inbox"/result["filename"]
    if hashlib.sha256(path.read_bytes()).hexdigest()!=result["sha256"]:
        raise ValueError("Landed file checksum does not match the source")
    result.update(verified_at=now(), flow_id=str(flow_run.id))
    write_json(HOME/"ingestion.json",result)
    get_run_logger().info("Verified %s historical rows and %s maps",result["rows"],result["maps"])
    return result


@flow(name="Ride history ingestion",persist_result=False)
def ingest():
    names = manifest.submit()
    refs = lookups.submit(names)
    rides = inspect_rides.submit(names)
    output = stage.submit(rides, refs)
    return check.submit(output).result()


if __name__=="__main__":
    import sys
    if "--serve" in sys.argv:
        ingest.serve(name="hourly-local-import",cron="0 * * * *",limit=1,
                     pause_on_shutdown=False,tags=["local","batch"])
    else:
        print(ingest())
