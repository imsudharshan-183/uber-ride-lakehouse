# Uber Ride Lakehouse

Trace a simulated ride from a **FastAPI** booking to a **Kafka** offset, a **Spark** microbatch and a row in a **Delta Lake** fact table. A separate **Prefect** flow brings in historical rides and checks the six reference tables used to enrich both sources.

The project runs on one Windows machine. It uses synthetic data and requires no cloud account, API keys, Docker or payment details.

[Quick start](#quick-start) · [Architecture](#architecture) · [Try the pipeline](#try-the-pipeline) · [Star schema](#star-schema) · [Verification](#verification)

## Quick start

Install Git, Python 3.12 with the Windows `py` launcher, and a JDK with `javac`. Set `JAVA_HOME` to the JDK directory. The project was tested on Windows with JDK 20.

```powershell
git clone https://github.com/imsudharshan-183/uber-ride-lakehouse.git
cd uber-ride-lakehouse
.\Setup.cmd
.\Start.cmd
```

Setup downloads seven synthetic input files from a pinned public GitHub revision, verifies their checksums, installs the app and Prefect into separate Python environments, and checks the Apache Kafka archive against its SHA-512 digest. Existing data files are left untouched. The [data loader](fetch_data.py) records the source repository ID, revision and file hashes.

Allow a minute or two for the services to start. The dashboard opens automatically. Wait for **Spark · Live** and a published batch before checking the totals.

| Local service | What to look for |
| --- | --- |
| [Ride dashboard](http://127.0.0.1:8765/) | Booking form, revenue, city rankings, pipeline counts and CSV export |
| [Prefect](http://127.0.0.1:4200/deployments) | Scheduled ingestion, task graph, retries, durations and logs |
| Kafka on `127.0.0.1:19092` | Topic `rides.v1`, consumer group `ride-lakehouse-v1` and a KRaft controller on port 19093 |

Use `.\Stop.cmd` to shut down all services. Closing the browser leaves the pipeline running.

## Architecture

```mermaid
flowchart TB
    subgraph Batch["Historical ingestion"]
        H["2,000 rides + 6 lookups"] --> P["Prefect flow"]
        P --> M["Reference snapshots"]
    end
    subgraph Live["Live bookings"]
        A["FastAPI"] --> K["Kafka · rides.v1"]
        K --> C["Python consumer"]
    end
    P -->|Validated history| I["Durable JSON inbox"]
    C -->|One file per ride| I
    M -->|Broadcast joins| S["Spark Structured Streaming"]
    I -->|Checkpointed file source| S
    S -->|Microbatch| D["SQLite transaction"]
    D --> Q["Quarantine"]
    D --> W["Dashboard + CSV"]
    D -->|delta-rs| L["Delta Lake snapshots"]
    L --> B["Bronze · raw events"]
    L --> E["Silver · enriched rides"]
    L --> G["Gold · facts and dimensions"]
```

### Historical ingestion

[ingestion.py](ingestion.py) runs on startup and at the top of each UTC hour while Prefect is running. Its five tasks read the [source manifest](files_array.json), check the six lookup tables and 43 ride fields in parallel, stage the batch, then verify the file checksum. Failed tasks retry twice. Unchanged input produces the same filename, so rerunning the flow does not duplicate the batch.

### Live ingestion

[api.py](api.py) validates each booking and [transport.py](transport.py) sends it to Kafka using the ride UUID as the key. The API returns a broker acknowledgement with a partition and offset. The consumer writes the event to a temporary file, atomically renames it into the inbox and then commits the Kafka offset. If the same message arrives again, the existing filename prevents duplicate delivery to Spark.

### Processing and publication

[stream.py](stream.py) reads both inputs from the inbox, parses the ride schema and joins six reference snapshots. Spark tracks processed files in its checkpoint. Restart the app after changing a reference table to reload the static joins.

[warehouse.py](warehouse.py) commits raw events, accepted rides and the batch ID in one SQLite transaction. The dashboard reads SQL views from that database. Each microbatch also publishes Delta snapshots under `runtime/pipeline/delta/`. Each table commits independently. The **Published** marker advances only after all writes finish. A restart retries incomplete publication.

| Layer | Data | Purpose |
| --- | --- | --- |
| Bronze | Raw events, filenames, rejection reasons and reference snapshots | Trace incoming records to their source |
| Silver | `stg_rides` and `silver_obt` | Query parsed fields and the latest enriched record per ride |
| Gold | `fact` and six dimensions | Analyze fares, bookings, vehicle types and geography |

## Try the pipeline

1. **Check the baseline.** In **Overview**, choose **Historical**. The sample contains 2,000 bookings, 1,362 completed rides and 638 cancellations. Completed fares including tips total **$167,635.89**.
2. **Replay the batch.** Open [Prefect deployments](http://127.0.0.1:4200/deployments), choose **hourly-local-import → Run → Quick run**, and inspect the five tasks. The staging log should say `Already staged` and the historical count should remain 2,000.
3. **Trace a booking.** Choose **Pipeline → Book a test ride → Create ride**. Follow its confirmation number and Kafka offset until the receipt says **Published to Gold**. The three layer counts should each increase by one.
4. **Inspect the result.** In **Overview**, filter by **Live bookings** and export the CSV. To send another demo booking from PowerShell, run `.\.venv\Scripts\python.exe connection.py`.

## Star schema

The [SQL model](model.sql) has one fact per ride. Facts retain fare components, tips, distance, duration, rating and pricing rates.

```mermaid
erDiagram
    DIM_BOOKING ||--|| FACT : ride_id
    DIM_PASSENGER ||--o{ FACT : passenger_id
    DIM_DRIVER ||--o{ FACT : driver_id
    DIM_VEHICLE ||--o{ FACT : vehicle_id
    DIM_PAYMENT ||--o{ FACT : payment_method_id
    DIM_LOCATION ||--o{ FACT : city_version
```

Booking, passenger, driver, vehicle and payment dimensions use the latest values (Type 1). Location preserves changes (Type 2). A fact joins to the location version observed at ingestion through `pickup_city_id` and `city_updated_at`. The first version defaults to January 1, 1970 when the source omits the timestamp.

The sample contains **718 conflicts** between ride status and cancellation reason. Silver flags them while retaining both values. The dashboard uses status to exclude cancelled fares. Invalid records, such as a negative fare or an unknown reference key, are available in the SQLite `quarantine` view.

## Verification

Run the following commands from the repository root after setup.

```powershell
# Five tests with temporary data, including replay and checkpoint recovery
.\.venv\Scripts\python.exe test_project.py

# End-to-end checks against a running stack after pending bookings finish
.\Verify.cmd
```

The [live verifier](verify.py) checks Prefect completion, Kafka consumer lag, Delta and SQL row counts, fact IDs, dimension joins, booking receipts and CSV output. In a settled pipeline, Kafka lag should be zero.

To query the serving database directly, open it with `.\.venv\Scripts\python.exe -m sqlite3 runtime\pipeline\rides.db` and run this query.

```sql
SELECT pickup_city,
       COUNT(*) AS bookings,
       SUM(fare_cents) / 100.0 AS collected_usd
FROM analytics
GROUP BY pickup_city
ORDER BY collected_usd DESC;
```

## Operating limits

- This is a single-machine demo. The Kafka broker has one replica and seven days of retention. The Spark driver collects each microbatch, and Delta snapshot rewrites accumulate history on disk.
- Keep the services on loopback. Use one stack at a time. Logs are in `runtime/`. Preserve the inbox, database, publication marker, Kafka data and Spark checkpoints together when backing up.
- On Windows, Spark may warn about missing native Hadoop tools. [LocalFS.java](LocalFS.java) handles local files and checkpoints with the JDK and inherited Windows permissions.

## References

- [Prefect on Windows](https://docs.prefect.io/v3/how-to-guides/self-hosted/server-windows) covers self-hosting the orchestration server.
- [Apache Kafka quickstart](https://kafka.apache.org/quickstart/) introduces brokers, topics, producers and consumers.
- [Spark Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html) explains microbatches, streaming sources and checkpoints.
- [Delta Lake for Python](https://delta-io.github.io/delta-rs/) covers reading and writing Delta tables with delta-rs.
- [FastAPI user guide](https://fastapi.tiangolo.com/tutorial/) covers request validation and HTTP endpoints.
