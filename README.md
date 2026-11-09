# OULAD Learning Analytics

Kafka → Spark (batch + streaming) → Delta Lake (Bronze/Silver/Gold) → Cassandra → FastAPI → React.
Six business requirements (BR1–BR6) on the Open University Learning Analytics Dataset.

## TL;DR

```bash
docker compose up -d --build                                          # 1. start everything
docker compose run --rm spark-batch                                   # 2. Bronze   (~1 min)
docker compose run --rm spark-batch python3 -m oulad.batch.silver     # 3. Silver   (~1 min)
docker compose run --rm spark-batch python3 -m oulad.batch.gold       # 4. Gold     (~2 min)
docker compose run --rm spark-batch python3 -m oulad.batch.model      # 5. BR5 model (~2.5 min)
docker compose run --rm spark-batch python3 -m oulad.batch.publish    # 6. → Cassandra (~30 s)
docker compose --profile streaming up -d                              # 7. live replay (BR1, BR2)
```

Open **http://localhost:8080**. Done.

---

## Before you start

- [ ] Docker with Compose v2 (`docker compose version`)
- [ ] About 8 GB RAM free for Docker
- [ ] The 7 OULAD CSVs in `dataset/` (`courses.csv`, `studentVle.csv`, …)

> **Fedora / SELinux:** already handled. Mounts use `:z`.

---

## Step by step

### 1. Start the stack

```bash
docker compose up -d --build
docker compose ps          # wait until everything says "healthy"
```

The first build takes a few minutes, mostly to download the images and jars.

### 2. Build the lakehouse (batch)

Run these **in order**. Each step reads the one before it.

| # | Command | What it makes | Time |
|---|---------|---------------|------|
| 1 | `docker compose run --rm spark-batch` | `bronze.*`: the CSVs as-is, all strings | ~1 min |
| 2 | `… python3 -m oulad.batch.silver` | `silver.*`: typed, cleaned, deduplicated | ~1 min |
| 3 | `… python3 -m oulad.batch.gold` | `gold.*`: star schema, marts, feature snapshots | ~2 min |
| 4 | `… python3 -m oulad.batch.model` | `gold.risk_scores`, `gold.model_metrics` | ~2.5 min |
| 5 | `… python3 -m oulad.batch.publish` | risk scores → Cassandra | ~30 s |

`…` = `docker compose run --rm spark-batch`

✅ **Check:** `docker compose run --rm spark-batch python3 -m oulad.checks` runs checks C1–C8 and should print 8 × `PASS`.

### 3. Start the live stream

```bash
docker compose --profile streaming up -d
```

This starts two containers:
- `replay-producer`: sends clicks and submissions to Kafka one simulated day at a time (5 s per day by default).
- `spark-streaming`: computes BR1 alerts and BR2 statuses into Cassandra.

✅ **Check:** the header of the web app shows **Simulated day** counting up.

### 4. Use the app

**http://localhost:8080**. Pick a class at the top (default `FFF 2014J`), then a tab:

| Tab | Who | What you see | Data from |
|-----|-----|--------------|-----------|
| BR1 Alerts | Tutor | Students inactive ≥ 14 days or far below the class, live | Cassandra (stream) |
| BR2 Submissions | Tutor | Who submitted on time, late, or not at all | Cassandra (stream) |
| BR3 My progress | Student | Me vs class quartiles vs students who passed before | Gold via Spark SQL |
| BR4 Materials | Course designer | 5 least-used materials, usage by type | Gold via Spark SQL |
| BR5 At-risk | Support team | Top-20 risk at week N, model vs baseline | Cassandra (batch) |
| BR6 Outcomes | Management | Withdrawal by IMD band, region, …; withdrawal timing | Gold via Spark SQL |

> BR5 scores exist for **2014** classes only. 2013 is the training data.

---

## Where to look (management UIs)

| What | Where |
|------|-------|
| Web app | http://localhost:8080 |
| API docs (Swagger) | http://localhost:8000/docs |
| Spark UI (Thrift Server) | http://localhost:4040 |
| SQL on the lakehouse | `docker compose exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000` |
| Cassandra shell | `docker compose exec cassandra cqlsh` |
| Kafka topics | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe` |
| Streaming logs | `docker compose logs -f spark-streaming` |

Try in beeline: `SHOW TABLES IN gold;` then `SELECT * FROM gold.model_metrics;`

---

## Common tasks

<details>
<summary><b>Replay faster or only some days</b></summary>

```bash
docker compose --profile streaming stop replay-producer
docker compose run --rm replay-producer python3 -m oulad.streaming.replay_producer \
  --from-day -25 --to-day 60 --seconds-per-day 1
```
`--rate 20000` sends at a fixed 20k events/s instead (for throughput benchmarks).
</details>

<details>
<summary><b>Start the replay over from day −25</b></summary>

```bash
docker compose --profile streaming stop
docker compose run --rm spark-batch python3 -m oulad.streaming.reset
docker compose --profile streaming up -d
```
This recreates the Kafka topics, deletes the stream checkpoint and `silver.stream_*` tables, and empties the stream's Cassandra tables. Batch tables are untouched.
</details>

<details>
<summary><b>Check that stream = batch (C9)</b></summary>

After the replay has passed the days you name:
```bash
docker compose run --rm spark-batch python3 -m oulad.checks C9 --days 0,30,60
```
</details>

<details>
<summary><b>Change the alert thresholds</b></summary>

Set these on `spark-streaming` in `docker-compose.yml`, then run the reset above:
- `ALERT_INACTIVE_DAYS` (default `14`): N days without activity
- `ALERT_LOW_ACTIVITY_RATIO` (default `0.25`): clicks in 7 days below this × class median
- `REPLAY_SECONDS_PER_DAY` (default `5`), on `replay-producer`
</details>

<details>
<summary><b>Edit job code</b></summary>

`src/backend/oulad/` is mounted into the Spark containers, so job edits need **no rebuild**. Just rerun the job.
Rebuild only after changing a Dockerfile or `requirements.txt`, or after changing the API or frontend:
`docker compose up -d --build api frontend`.
</details>

<details>
<summary><b>Stop / wipe</b></summary>

```bash
docker compose --profile streaming down      # stop, keep data
docker compose --profile streaming down -v   # stop and DELETE all data volumes
```
</details>

---

## Something broke?

| Symptom | Fix |
|---------|-----|
| A job says `Table or view not found: bronze.…` | You skipped a step. Run the batch steps in order. |
| App says "API unreachable" | `docker compose ps`. Is `spark-thrift` healthy? It needs ~1 min after start. |
| BR1/BR2 empty | The stream is not running, or has not reached that day yet. Check `docker compose logs spark-streaming`. |
| BR5 empty | You picked a 2013 class, or skipped `model` / `publish`. |
| Spark job killed (exit 137) | Docker is out of memory. Give it more RAM. |

---

## Layout

```
docker-compose.yml          # the whole stack
src/backend/oulad/
  cleaning.py               # Silver rules, shared by batch and stream
  rules.py                  # BR1 alert + BR2 status rules, shared by batch and stream
  batch/                    # bronze → silver → gold → model → publish
  streaming/                # replay_producer, alerts (Structured Streaming), reset
  checks.py                 # correctness checks C1–C9
  api/                      # FastAPI
src/backend/<tool>/         # one Dockerfile + config per service
src/frontend/               # React + Vite + TypeScript
```
