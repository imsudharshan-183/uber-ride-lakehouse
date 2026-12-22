"""Both historical data and live events enter a single checkpointed Spark stream."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from warehouse import ROOT, SCHEMA, prepare, commit, publish

from broker import HOME
# table -> ride key, lookup key, fields and their output aliases
JOINS = {
    "map_cities": ("pickup_city_id", "city_id", "city:pickup_city state region updated_at:city_updated_at"),
    "map_payment_methods": ("payment_method_id", "payment_method_id", "payment_method is_card requires_auth"),
    "map_ride_statuses": ("ride_status_id", "ride_status_id", "ride_status is_completed"),
    "map_vehicle_types": ("vehicle_type_id", "vehicle_type_id", "vehicle_type description base_rate per_mile per_minute"),
    "map_vehicle_makes": ("vehicle_make_id", "vehicle_make_id", "vehicle_make"),
    "map_cancellation_reasons": ("cancellation_reason_id", "cancellation_reason_id",
                                  "cancellation_reason cancellation_reason_id:reason_key")
}


def spark_session(home):
    import pyspark
    from pyspark.sql import SparkSession
    os.environ.update(SPARK_LOCAL_IP="127.0.0.1", PYSPARK_PYTHON=sys.executable)
    # The JVM can keep native libraries open past SparkSession.stop().
    # Keep its scratch directory outside any disposable test warehouse.
    tmp = ROOT / "runtime" / "tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    os.environ.update(TMP=str(tmp), TEMP=str(tmp))
    builder = (SparkSession.builder.master("local[2]").appName("Uber Ride Lakehouse")
               .config("spark.driver.bindAddress","127.0.0.1")
               .config("spark.driver.host","127.0.0.1")
               .config("spark.ui.enabled","false")
               .config("spark.sql.session.timeZone","UTC")
               .config("spark.sql.adaptive.enabled","false")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", (home/"spark-warehouse").as_uri()))
    if os.name == "nt":
        if not os.getenv("JAVA_HOME"):
            for path in (r"C:\Program Files\Java\jdk-20",r"C:\Program Files\Java\jdk-21"):
                if Path(path).is_dir():
                    os.environ["JAVA_HOME"] = path
                    break
        javac = (str(Path(os.environ["JAVA_HOME"])/"bin"/"javac.exe")
                 if os.getenv("JAVA_HOME") else shutil.which("javac"))
        if not javac:
            raise RuntimeError("Set JAVA_HOME to a JDK with javac.")
        classes = home / "classes"
        classes.mkdir(exist_ok=True)
        target = classes / "LocalFS.class"
        if not target.exists() or target.stat().st_mtime < (ROOT/"LocalFS.java").stat().st_mtime:
            jars = Path(pyspark.__file__).parent / "jars" / "*"
            subprocess.run([javac,"-proc:none","-cp",str(jars),"-d",str(classes),str(ROOT/"LocalFS.java")],check=True)
        builder = (builder.config("spark.driver.extraClassPath",str(classes))
                   .config("spark.hadoop.fs.file.impl","LocalFS")
                   .config("spark.sql.streaming.checkpointFileManagerClass",
                           "org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def transform(spark, home, maps):
    from pyspark.sql import functions as F
    schema = ", ".join(k+" "+v for k,v in SCHEMA.items())
    raw = spark.readStream.option("pathGlobFilter","*.json").text(str(home/"inbox"))
    rides = (raw.select(F.input_file_name().alias("file"), F.col("value").alias("raw_json"),
                        F.from_json("value",schema).alias("ride"))
             .select(F.substring_index("file","/",-1).alias("filename"),"raw_json","ride.*")
             .withWatermark("booking_timestamp", "3 minutes"))
    folder = home / "reference"
    folder.mkdir(exist_ok=True)
    for name, (left, right, columns) in JOINS.items():
        file = folder / (name+".json")
        file.write_text("\n".join(map(json.dumps,maps[name])), encoding="utf-8")
        fields = [F.col(x.split(":")[0]).alias(x.split(":")[-1]) for x in columns.split()]
        ref = spark.read.json(str(file)).select(F.col(right).alias("_id"), *fields)
        rides = rides.join(F.broadcast(ref), rides[left]==ref["_id"], "left").drop("_id")
    return rides.withColumn("booking_timestamp",
                            F.date_format("booking_timestamp","yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))


def start(home=HOME, once=False):
    maps = prepare(home,staged=home==HOME)
    publish(home, maps)
    city_ids = {r["city_id"] for r in maps["map_cities"]}
    spark = spark_session(home)
    def sink(frame, batch_id):
        rows = [r.asDict() for r in frame.collect()]
        commit(home, batch_id, rows, city_ids)
        publish(home)
        print(f"Batch {batch_id} published ({len(rows)} events)", flush=True)
    writer = (transform(spark, home, maps).writeStream.queryName("ride_events")
              .option("checkpointLocation",str(home/"checkpoint")).foreachBatch(sink))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="2 seconds")
    return spark, writer.start()


if __name__ == "__main__":
    spark, query = start(once="--once" in sys.argv)
    try:
        query.awaitTermination()
    finally:
        spark.stop()
