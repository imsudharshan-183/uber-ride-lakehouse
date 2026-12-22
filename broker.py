"""Run an Apache Kafka KRaft node privately on this machine."""
import base64
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parent
TOOLS = ROOT / "runtime" / "tools"
VERSION = "4.2.2"
DIST = f"kafka_2.13-{VERSION}"
SHA512 = ("acb9961f7ec72f5ff1544afdfbcca39030f2c9ca0d80e8466cf961bd83ae2030"
          "bafc28d2577f3f1a099b39c06e6252b8886c1eaf6477f2a2aca8be8b68c0b25e")
SERVER = "127.0.0.1:19092"
TOPIC = "rides.v1"
HOME = ROOT / "runtime" / "pipeline"


def install():
    TOOLS.mkdir(parents=True, exist_ok=True)
    if (TOOLS / DIST / "libs" / f"{DIST}.jar").exists():
        return
    archive = TOOLS / "kafka.tgz"
    def valid():
        if not archive.exists():
            return False
        with archive.open("rb") as f:
            return hashlib.file_digest(f, "sha512").hexdigest() == SHA512
    if not valid():
        for base in ("dlcdn.apache.org/kafka","archive.apache.org/dist/kafka"):
            url = f"https://{base}/{VERSION}/{DIST}.tgz"
            try:
                with urllib.request.urlopen(url, timeout=300) as source, archive.open("wb") as output:
                    shutil.copyfileobj(source, output)
                if valid():
                    break
            except OSError as exc:
                print(exc)
    if not valid():
        raise RuntimeError("Kafka archive does not match the Apache SHA-512 checksum")
    with tarfile.open(archive) as tar:
        tar.extractall(TOOLS, filter="data")


def start(log):
    base = TOOLS / DIST
    if not (base/"libs").exists():
        raise RuntimeError("Run Setup.cmd to install Apache Kafka first.")
    jdk = os.getenv("JAVA_HOME") or next((p for p in
          (r"C:\Program Files\Java\jdk-21",r"C:\Program Files\Java\jdk-20") if Path(p).is_dir()), None)
    java = str(Path(jdk)/"bin"/"java.exe") if jdk else "java"
    data = ROOT / "runtime" / "kafka"
    data.mkdir(exist_ok=True)
    conf = data / "server.properties"
    conf.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:19093
listeners=PLAINTEXT://{SERVER},CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://{SERVER}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={(data/'data').as_posix()}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
num.partitions=1
auto.create.topics.enable=false
log.retention.hours=168
log.cleaner.dedupe.buffer.size=16777216
num.network.threads=2
num.io.threads=3
""")
    args = [java, "-Xms96m", "-Xmx320m", "-XX:ActiveProcessorCount=2",
            "-Dkafka.logs.dir="+str(data/"logs"),
            "-Dlog4j2.configurationFile="+(base/"config"/"log4j2.yaml").as_uri(),
            "-cp", str(base/"libs"/"*")]
    if not (data/"data"/"meta.properties").exists():
        cluster = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
        subprocess.run(args+["kafka.tools.StorageTool","format","--standalone","-t",cluster,"-c",str(conf)],
                       cwd=data, check=True, stdout=log, stderr=subprocess.STDOUT,timeout=90)
    return subprocess.Popen(args+[str(ROOT/"BrokerMain.java"),str(conf)],cwd=data,
                            stdin=subprocess.PIPE,stdout=log,stderr=subprocess.STDOUT)


if __name__ == "__main__":
    install()
