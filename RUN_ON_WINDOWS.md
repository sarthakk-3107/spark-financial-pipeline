# Running on Windows (CMD)

Step-by-step instructions for running the platform on Windows Command Prompt. No Git Bash, WSL, or PowerShell required — plain `cmd.exe` is fine.

---

## Prerequisites

1. **Docker Desktop for Windows** installed and running
   - Download: https://www.docker.com/products/docker-desktop/
   - Open Docker Desktop → Settings → Resources → set Memory to **at least 6 GB** (8 GB recommended)
   - Verify in CMD:
     ```cmd
     docker --version
     docker compose version
     ```
     Both commands should print versions. If `docker compose version` fails, your Docker Desktop is too old — update it.

2. **Ports free on localhost**: 8080, 8081, 8088, 4040, 7077, 9092, 29092
   - Quick check:
     ```cmd
     netstat -ano | findstr "8080 8081 8088 9092"
     ```
     No output = all ports free.

3. **About 5 GB of free disk** for the Docker images.

---

## Step 1 — Extract and open the project

Unzip the file, then open Command Prompt and `cd` into the extracted folder:

```cmd
cd C:\path\to\spark-financial-pipeline
```

Verify you're in the right place:

```cmd
dir
```

You should see `docker-compose.yml`, `Dockerfile`, `README.md`, and folders like `src`, `scripts`, `sql`.

---

## Step 2 — Build and start the stack

Either run the helper batch script:

```cmd
scripts\start_stack.bat
```

Or run the commands manually:

```cmd
docker compose up -d --build
```

**First run takes 3-5 minutes** — Docker downloads the Spark, Kafka, Zookeeper, and Airflow images and builds the custom Spark image with Python deps. Subsequent runs start in ~30 seconds.

Wait about 60 seconds after the command returns, then verify containers are up:

```cmd
docker compose ps
```

You should see 5 containers in the `running` state: `spark-master`, `spark-worker`, `kafka`, `zookeeper`, `airflow`.

**Web UIs available in your browser:**

| Service | URL |
|---------|-----|
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| Airflow      | http://localhost:8088 (login: `admin` / `admin`) |

---

## Step 3 — Generate synthetic data

```cmd
docker compose exec spark-master python /opt/spark-apps/src/etl/data_generator.py --rows 100000
```

This creates three CSVs under `.\data\raw\` on your Windows machine:
- `transactions.csv` (100,000 rows)
- `customers.csv` (5,000 rows)
- `merchants.csv` (1,000 rows)

Verify they exist:

```cmd
dir data\raw
```

---

## Step 4 — Run the batch ETL

```cmd
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/etl/batch_etl.py
```

Takes about 1-2 minutes. You'll see logs streaming through the pipeline stages: read → clean → enrich (broadcast joins) → RDD region map → derived columns → DQ checks → write Parquet → write ORC → register in Hive catalog.

When it finishes, check the output:

```cmd
dir data\processed\transactions_curated
```

You should see partition directories like `txn_date=2025-05-01\region=AMER\`.

---

## Step 5 — Run Spark SQL analytics

```cmd
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/analytics/spark_sql_analytics.py
```

Prints seven HiveQL queries with their results to the console — top merchants, customer velocity, daily revenue with moving averages, channel mix, high-risk patterns, dormant customers, and a cardinality profile.

---

## Step 6 — Run the streaming pipeline (optional)

The streaming pipeline needs two terminals running side by side.

**Terminal 1 — start the Spark streaming consumer:**

Open a new Command Prompt, `cd` to the project folder, then:

```cmd
docker compose exec spark-master spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /opt/spark-apps/src/streaming/streaming_processor.py
```

Wait until you see `Streaming queries running. Ctrl-C to stop.`

**Terminal 2 — start the Kafka producer:**

Open another Command Prompt, `cd` to the project folder, then:

```cmd
docker compose exec spark-master python /opt/spark-apps/src/streaming/kafka_producer.py --bootstrap kafka:9092 --topic transactions-raw --rate 5
```

You'll see events being published. Switch back to Terminal 1 — every ~20 seconds the streaming job prints velocity-alert micro-batches to the console. Fraud alerts are also written to `.\data\processed\fraud_alerts\` partitioned by `alert_date` and `alert_type`.

Stop either side with `Ctrl+C`.

---

## Step 7 — Run via Airflow (optional)

1. Open http://localhost:8088 in your browser
2. Log in: `admin` / `admin`
3. Find the DAG `financial_pipeline_daily` in the list
4. Toggle it **on** (the switch on the left)
5. Click the **trigger** button (the ▶ icon) to run it on demand

The DAG runs: generate data → batch ETL → analytics → DQ summary, with retries on failure.

---

## Step 8 — Run the tests (optional)

```cmd
docker compose exec spark-master bash -c "cd /opt/spark-apps && python -m pytest tests/ -v"
```

You should see six tests pass: clean drops invalid rows, currency normalization, dimension joins, region mapping, high-risk flag logic, and risk-weighted amount math.

---

## Step 9 — Shut everything down

```cmd
docker compose down
```

Containers are removed but your data under `.\data\` is preserved on your Windows filesystem. Next time you run `docker compose up -d` it starts in ~30 seconds.

---

## One-line shortcuts (helper .bat files)

For convenience, the same workflows are also wrapped in batch scripts:

```cmd
scripts\start_stack.bat       REM bring everything up
scripts\run_batch.bat         REM data gen + ETL + analytics
scripts\run_streaming.bat     REM streaming consumer (terminal 1)
scripts\run_producer.bat      REM Kafka producer (terminal 2)
scripts\run_tests.bat         REM pytest suite
scripts\stop_stack.bat        REM tear down
```

Run any of them from the project root in CMD.

---

## Troubleshooting

**`docker compose` says "command not found"**
You have an old Docker. Either upgrade Docker Desktop, or use the legacy syntax `docker-compose` (hyphen) — same commands otherwise.

**Containers won't start, port already in use**
Something else on your machine is using one of the ports. Find the culprit:
```cmd
netstat -ano | findstr "8080"
```
The last column is the PID. Either stop that process or change the port mapping in `docker-compose.yml`.

**Build is extremely slow / fails on the curl steps in Dockerfile**
You're behind a corporate proxy or have spotty internet. The Dockerfile downloads Kafka jars from Maven Central — if those fail, the build fails. Retry once your connection is stable.

**Streaming job: "Failed to find data source: kafka"**
The `--packages` flag is missing or wrong. Make sure the streaming spark-submit command includes:
```
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
```

**ETL fails with "FAILFAST" schema error**
Real-world dirty data hit a schema we expected to be clean. Either fix the CSV or relax the schema. For the demo path (generated data), this shouldn't happen — but if it does, regenerate with:
```cmd
docker compose exec spark-master python /opt/spark-apps/src/etl/data_generator.py --rows 100000
```

**"Cannot connect to the Docker daemon"**
Docker Desktop isn't running. Start it from the Start Menu and wait for the whale icon in the system tray to stop animating.

**Out-of-memory errors during ETL or streaming**
Docker Desktop's memory limit is too low. Open Docker Desktop → Settings → Resources → bump Memory to 8 GB and click Apply & Restart.

**I want to wipe everything and start fresh**
```cmd
docker compose down -v
rmdir /s /q data\processed
rmdir /s /q data\checkpoints
rmdir /s /q data\raw
mkdir data\raw data\processed data\checkpoints
```
Then back to Step 2.
