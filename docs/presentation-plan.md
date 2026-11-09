# Presentation plan

Deliverables: slides as a PDF, plus a 20–30 min video (mp4/webm) combining the slides with a live demo. Total runtime here: 25 min.

| # | Time | Length | Medium | Content |
|---|------|--------|--------|---------|
| 1 | 0:00 | 2 min | Slides | Business context and business requirements BR1–BR6 |
| 2 | 2:00 | 4 min | Slides | Data characteristics, and how each one supports the BRs |
| 3 | 6:00 | 6 min | Slides | Why this tech stack, compared with similar technologies |
| 4 | 12:00 | 5 min | Live demo | ETL with every container up: terminals and each tool's management UI |
| 5 | 17:00 | 4 min | Live demo | Clicking through the frontend, one business use case at a time |
| 6 | 21:00 | 4 min | Slides | Evaluation and benchmark results |

## 1. Business context and requirements (slides, 2 min)
- The OULAD domain: an online university, modules and presentations (B/J), students, the VLE, and assessments.
- Stakeholders and BR1–BR6, from `report/Sections/usecase.tex`:
  - BR1: inactivity alerts for tutors.
  - BR2: submission status.
  - BR3: a student's position compared with their cohort.
  - BR4: material usage.
  - BR5: risk scores.
  - BR6: outcome gaps across student groups.

## 2. Data characteristics (slides, 4 min)
- The 7 CSVs, about 10.66M `studentVle` rows, and the 4V view, from `report/Sections/data.tex`.
- For each characteristic, which BR it enables. For example:
  - Daily click aggregates are replayed as a stream (velocity) → BR1, BR2.
  - `final_result` is the label → BR5.
  - Banked results and interactions after unregistration are quality rules → BR1, BR2.

## 3. Tech stack and comparison (slides, 6 min)
- The stack: Kafka 3.9 → Spark 3.5 batch and Structured Streaming → Delta medallion (Bronze/Silver/Gold) with Hive Metastore and the Spark Thrift Server → Cassandra for serving → FastAPI + React.
- The alternatives, which are the ones benchmarked: DuckDB on a single node (batch) and Flink (streaming).
- Why the versions are pinned: the Cassandra connector requires Spark 3.5, and Spark's Hive client requires HMS 3.x.
- Architecture diagrams are made in Excalidraw only.

## 4. ETL demo (live, 5 min)
- `docker compose ps` shows every service healthy.
- Batch:
  - Run Bronze live (about 40 s).
  - Silver, Gold and publishing to Cassandra are longer runs, so pre-run them or cut the wait in editing.
  - Show the layer tables in the Spark UI (:4040) and through Spark SQL, and show click totals matching across layers (check C2).
- Streaming:
  - Start the Kafka replay and the streaming job here, so alerts are already accumulating when segment 5 starts.
  - Show the Spark Structured Streaming tab, Kafka topic offsets, and rows arriving in Cassandra.

## 5. Frontend use cases (live, 4 min)
That's about 40 s per BR, so script every click. Each BR shown working earns grading points (4/n per 10).

| BR | User | Screen shows | Served from |
|----|------|--------------|-------------|
| BR1 | Tutor | Students inactive ≥ N days on simulated day d, updating live | Cassandra `alerts_by_module` |
| BR2 | Tutor, module leader | Students with no first TMA submitted; submission status per assessment | Cassandra `submission_status_by_assessment` |
| BR3 | Student | Own position against the class and the passing group for a week | Gold `mart_cohort_weekly` (Spark SQL) |
| BR4 | Course designer | Five least-used materials for a class | Gold mart (Spark SQL) |
| BR5 | Student support | Highest-risk students at week 4 | Cassandra `risk_by_module` |
| BR6 | Management | Withdrawal rate, lowest vs highest IMD band | Gold mart (Spark SQL) |

## 6. Evaluation and benchmarks (slides, 4 min)
Report section 7 needs all three of these, so all three are covered here, not just performance:
- Correctness: checks C1–C9 from `report/Sections/result.tex`, including streaming results matching batch results (C9).
- Performance:
  - Spark vs DuckDB for batch.
  - Spark Structured Streaming vs Flink for alert latency and throughput.
- Effectiveness:
  - The per-BR application tasks (result.tex table).
  - The BR5 model against its baseline.
  - The SUS/task results.

## What the build must deliver for this plan
- Pipelines, in this order, because each step feeds the next:
  1. Silver.
  2. Gold (star schema, marts, feature snapshots, BR5 model).
  3. Publish to Cassandra.
  4. Kafka replay producer.
  5. Streaming alerts (BR1, BR2). They need Silver baselines, and they're verified against a batch recomputation.
- API endpoints and frontend screens for the six use cases above.
- A benchmark harness producing the segment 6 numbers.

## Open decisions
- Management UIs:
  - Spark has its UI on :4040.
  - Kafka and Cassandra have no built-in UI. Either add a UI container (e.g. a Kafka web UI) or show them in the terminal (`kafka-console-consumer`, `cqlsh`).
- The slide tool. The output is a PDF, and diagrams must be Excalidraw exports.
- Who presents each segment.
