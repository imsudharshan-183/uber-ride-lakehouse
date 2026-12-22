"""Launch the loopback-only services, own their lifetimes, and run the initial flow."""
import os
import socket
import subprocess
import time
import urllib.request
from contextlib import ExitStack, contextmanager

import broker
from broker import ROOT, HOME
from warehouse import land

PREFECT = ROOT/".prefect-env"/"Scripts"/"python.exe"
PREFECT_URL = "http://127.0.0.1:4200"
RUNTIME = ROOT/"runtime"


def env():
    values = os.environ.copy()
    for key in list(values):
        if key.startswith("PREFECT_"):
            del values[key]
    values.update(PREFECT_HOME=str(RUNTIME/"prefect"),PREFECT_API_URL=PREFECT_URL+"/api",
                  PREFECT_SERVER_ANALYTICS_ENABLED="false",PREFECT_SERVER_CSRF_PROTECTION_ENABLED="true",
                  PREFECT_SERVER_UI_API_URL=PREFECT_URL+"/api",PREFECT_SERVER_EPHEMERAL_ENABLED="false",
                  PREFECT_SERVER_UI_SHOW_PROMOTIONAL_CONTENT="false",PYTHONUTF8="1",
                  NO_PROXY="127.0.0.1,localhost")
    return values


def end_process(p):
    if p.poll() is None:
        subprocess.run(["taskkill.exe","/PID",str(p.pid),"/T","/F"],stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL,timeout=20)
        p.wait(timeout=20)


def end_broker(p):
    if p.poll() is None:
        p.stdin.close()
        try:
            p.wait(35)
        except subprocess.TimeoutExpired:
            end_process(p)


def ready(port):
    try:
        with socket.create_connection(("127.0.0.1",port),.25):
            return True
    except OSError:
        return False


def healthy():
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
                PREFECT_URL+"/api/health",timeout=2) as r:
            return r.status==200
    except OSError:
        return False


@contextmanager
def services():
    HOME.mkdir(parents=True,exist_ok=True)
    for port in (4200,19092,19093):
        if ready(port):
            raise RuntimeError(f"Port {port} already in use. Stop the previous stack first.")
    with ExitStack() as stack:
        def log(name):
            return stack.enter_context((RUNTIME/(name+".log")).open("ab"))
        def start(name,args):
            child = subprocess.Popen([str(PREFECT),*args],cwd=ROOT,env=env(),stdout=log(name),
                                     stderr=subprocess.STDOUT)
            stack.callback(end_process,child)
            return child
        print("Starting Apache Kafka and Prefect on localhost...",flush=True)
        kafka = broker.start(log("broker"))
        stack.callback(end_broker,kafka)
        server = start("prefect-server",["-m","prefect","server","start","--host","127.0.0.1",
                                        "--port","4200","--analytics-off"])
        for _ in range(120):
            if server.poll() is not None or kafka.poll() is not None:
                raise RuntimeError("See runtime/broker.log and runtime/prefect-server.log")
            if ready(19092) and ready(4200) and healthy():
                break
            time.sleep(1)
        else:
            raise RuntimeError("Startup timed out. Inspect runtime logs.")
        print("Running the Prefect history flow. Open "+PREFECT_URL+" for logs.",flush=True)
        first = start("ingestion",["ingestion.py"])
        if first.wait(timeout=180):
            raise RuntimeError("Prefect flow failed. See runtime/ingestion.log.")
        # Migrate previous local demo events once. History comes exclusively from Prefect.
        for file in (RUNTIME/"inbox").glob("live-*.json"):
            if not (HOME/"inbox"/file.name).exists():
                land(HOME,file.name,file.read_bytes())
        runner = start("scheduler",["ingestion.py","--serve"])
        yield {"server":server,"runner":runner,"broker":kafka}
