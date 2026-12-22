"""Run one loopback web server and one local Spark query."""
import csv
import io
import os
import json
import threading
import traceback
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, Response
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

import stream
from services import services, PREFECT_URL
from transport import RideBus, KafkaError, TOPIC
from data import generate_uber_ride_confirmation
from warehouse import ROOT, GOLD, prepare, session

HOME = stream.HOME
status = {"engine":"Starting"}
stop = threading.Event()
children = {}


class Booking(BaseModel):
    model_config = ConfigDict(extra="forbid",allow_inf_nan=False)
    city: int = Field(default=1,ge=1,le=10)
    vehicle: int = Field(default=1,ge=1,le=5)
    payment: int = Field(default=1,ge=1,le=4)
    miles: float = Field(default=8.5,ge=0.1,le=500)
    minutes: int = Field(default=24,ge=1,le=1440)
    cancelled: bool = False


def worker():
    spark = None
    try:
        spark, query = stream.start(HOME)
        status["engine"] = "Live"
        while not stop.wait(1):
            if not query.isActive:
                raise RuntimeError(query.exception() or "Query stopped")
        query.stop()
    except Exception:
        traceback.print_exc()
        status["engine"] = "Stopped"
    finally:
        if spark:
            spark.stop()


@asynccontextmanager
async def lifespan(app):
    prepare(HOME,staged=True)
    app.state.bus = RideBus(HOME)
    stop.clear()
    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        app.state.bus.close()
        thread.join(30)


app = FastAPI(title="Ride Lakehouse", lifespan=lifespan, docs_url=None, redoc_url=None)
app.add_middleware(TrustedHostMiddleware,allowed_hosts=["localhost","127.0.0.1","testserver"])


@app.get("/")
@app.get("/book")
def home():
    return FileResponse(ROOT/"index.html",headers={"Cache-Control":"no-store"})


@app.post("/book",status_code=202)
def book(order: Booking):
    if status["engine"] == "Stopped":
        raise HTTPException(503,"Spark stopped. Restart the app to resume ingestion.")
    if children and children["broker"].poll() is not None:
        raise HTTPException(503,"Kafka is offline")
    try:
        return app.state.bus.send(generate_uber_ride_confirmation(**order.model_dump()))
    except KafkaError as exc:
        raise HTTPException(503,"Kafka acknowledgement failed") from exc


def published():
    path = HOME/"published"
    return int(path.read_text() or "-1") if path.exists() else -1


@app.get("/api/rides/{ride_id}")
def receipt(ride_id: UUID):
    with session(HOME) as db:
        row = db.execute("SELECT * FROM analytics WHERE ride_id=?", (str(ride_id),)).fetchone()
        batch = db.execute("SELECT MAX(batch_id) FROM batches").fetchone()[0]
        if row:
            state = "Published" if batch==published() else "Writing Delta"
            return dict(row) | {"state":state}
        filename = f"live-{ride_id}.json"
        error = db.execute("SELECT rejection FROM quarantine WHERE filename=?", (filename,)).fetchone()
        if error:
            return {"state":"Rejected","error":error[0]}
        if db.execute("SELECT 1 FROM kafka_receipts WHERE ride_id=?", (str(ride_id),)).fetchone():
            return {"state":"Queued"}
        if not (HOME/"inbox"/filename).exists():
            raise HTTPException(404, "Ride not found")
        return {"state":"Queued"}


def filters(city, source):
    if source not in ("all","live","bulk"):
        raise HTTPException(422,"Unknown source")
    return (" WHERE (?='' OR pickup_city=?) AND (?='all' OR source=?)", (city,city,source,source))


@app.get("/api/dashboard")
def dashboard(city:str="", source:str="all"):
    where, params = filters(city,source)
    with session(HOME) as db:
        db.execute("BEGIN")
        def rows(sql, args=()):
            return [dict(r) for r in db.execute(sql,args)]
        def view(sql, tail=""):
            return rows(sql+" FROM analytics"+where+tail,params)
        summary = view("""SELECT COUNT(*) total, COUNT(*) FILTER (WHERE ride_status='Completed') completed,
                          COALESCE(SUM(fare_cents),0)/100.0 revenue,
                          COALESCE(AVG(distance_miles) FILTER(WHERE ride_status='Completed'),0) miles""")[0]
        daily = view("SELECT substr(booking_timestamp,1,10) day, COUNT(*) n",
                     " GROUP BY day ORDER BY day")
        cities = view("SELECT pickup_city name,COUNT(*) n"," GROUP BY name ORDER BY n DESC,name")
        recent = view("SELECT *"," ORDER BY booking_timestamp DESC,ride_id DESC LIMIT 12")
        tables = {name:db.execute("SELECT COUNT(*) FROM "+name).fetchone()[0]
                  for name in ("bronze","quarantine","silver_obt",*GOLD)}
        batches = rows("SELECT * FROM batches ORDER BY batch_id DESC LIMIT 6")
        warnings = db.execute("SELECT COUNT(*) FROM silver_obt WHERE quality_note IS NOT NULL").fetchone()[0]
        delivery = dict(db.execute("""SELECT COUNT(*) AS accepted, COUNT(landed_at) AS landed,
                        MAX(kafka_offset) AS latest_offset FROM kafka_receipts""").fetchone())
        options = rows("SELECT pickup_city_id id, pickup_city name FROM dim_location WHERE __END_AT IS NULL ORDER BY 1")
    ingestion = json.loads((HOME/"ingestion.json").read_text())
    ingestion["server"] = PREFECT_URL
    ingestion["scheduler"] = "Running" if all(children[k].poll() is None for k in ("server","runner")) else "Stopped"
    delivery.update(topic=TOPIC,state=app.state.bus.state if children["broker"].poll() is None else "Offline")
    return dict(**status,ingestion=ingestion,kafka=delivery,summary=summary,daily=daily,cities=cities,recent=recent,tables=tables,
                batches=batches,warnings=warnings,options=options,published=published())


@app.get("/rides.csv")
def download(city:str="", source:str="all"):
    where, params = filters(city,source)
    out = io.StringIO(newline="")
    writer = csv.writer(out)
    with session(HOME) as db:
        cur = db.execute("""SELECT confirmation_number,booking_timestamp,pickup_city,vehicle_type,
                         payment_method,ride_status,distance_miles,duration_minutes,fare_cents/100.0 AS fare_usd,
                         source,quality_note FROM analytics"""+where+" ORDER BY booking_timestamp DESC",params)
        writer.writerow([x[0] for x in cur.description])
        for row in cur:
            writer.writerow(["'"+v if isinstance(v,str) and v.lstrip().startswith(("=","-","+","@")) else v for v in row])
    return Response(out.getvalue(),media_type="text/csv",headers={"Content-Disposition":"attachment; filename=rides.csv"})


def serve(open_browser=False):
    import socket
    import uvicorn
    import webbrowser
    os.chdir(ROOT)
    url = "http://127.0.0.1:8765/"
    server = uvicorn.Server(uvicorn.Config(app,host="127.0.0.1",port=8765,access_log=False))
    with socket.socket() as sock:
        # Reserve the port before creating the worker that owns the checkpoint.
        sock.bind(("127.0.0.1",8765))
        request = ROOT / "runtime" / "stop.request"
        request.unlink(missing_ok=True)
        def monitor():
            while not server.started:
                if stop.wait(.2):
                    return
            if open_browser:
                webbrowser.open(url)
            while not stop.wait(.5):
                if request.exists():
                    request.unlink(missing_ok=True)
                    server.should_exit = True
                    return
        threading.Thread(target=monitor,daemon=True).start()
        print("Local dashboard at", url, flush=True)
        with services() as processes:
            children.update(processes)
            server.run(sockets=[sock])


if __name__ == "__main__":
    serve()
