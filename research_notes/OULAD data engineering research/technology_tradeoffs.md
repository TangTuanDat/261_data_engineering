# Technology Trade-offs for an OULAD Data Engineering Project (Kafka, Spark, Cassandra, Lakehouse)

Context: 3-person student team, laptop/Docker or cloud free tier, OULAD (~10.6M clickstream rows, ~450 MB CSV plus small tables). Planned design: Kafka replays clickstream by simulated day, Spark Structured Streaming computes windowed engagement and writes alerts to Cassandra, Spark batch builds a Bronze/Silver/Gold lakehouse and star schema, plus weekly feature snapshots for a risk model. All web sources were accessed on 2026-11-07. Pricing and free-tier facts are as of that date unless noted.

## Analytical store options (BigQuery, Hive, Databricks, Delta Lake/Iceberg, Synapse, Redshift)

### Takeaway
For a laptop/Docker project, open-source Delta Lake (or Iceberg) on local Spark is the most feasible primary analytical store. It costs nothing, needs no cloud account, supports MERGE, time travel and streaming read/write, and fits the medallion design directly. Hive 4 (Docker image, metastore + HiveServer2) is a good open-source alternative or catalog/SQL layer. BigQuery sandbox is a realistic cloud alternative for a benchmark: no credit card, 10 GiB lifetime storage, 1 TiB of queries per month. Its limits are no streaming, no DML, and a 60-day table expiry. Databricks Free Edition works but is serverless-only and quota-limited. Redshift's trial is a 90-day credit, and Synapse could not be verified.

### Cited Findings
**Google BigQuery (sandbox / free tier)**
- The BigQuery sandbox works "without providing a credit card or creating a billing account for your project" — [Google Cloud docs: BigQuery sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
- Sandbox storage is "a lifetime limit of 10 GiB of storage" that is not refunded when data is deleted. Query compute is "1 TiB of processed query data each month" — [BigQuery sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
- In the sandbox, "tables, views, and partitions automatically expire after 60 days." Streaming data, DML statements and the BigQuery Data Transfer Service are not supported — [BigQuery sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
- To remove sandbox limits, the user must add payment information and upgrade — [Estuary (third-party)](https://estuary.dev/bigquery-sandbox/); consistent with [BigQuery sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)
- The official pricing page (cloud.google.com/bigquery/pricing) could not be parsed by the fetch tool, so the post-free-tier on-demand $/TiB price was **not verified** (see Gaps).

**Apache Hive 4 (Docker)**
- The official Hive quickstart runs HiveServer2 with an embedded metastore via the `apache/hive` Docker image on ports 10000/10002 and connects with `beeline -u 'jdbc:hive2://hiveserver2:10000/'`. A standalone metastore runs with `SERVICE_NAME=metastore` on port 9083, and Postgres can serve as the metastore DB through a provided docker-compose — [Hive quickstart](https://hive.apache.org/development/quickstart); [Docker Hub apache/hive](https://hub.docker.com/r/apache/hive)
- The Iceberg project's Hive quickstart uses `HIVE_VERSION=4.2.0`. Hive 4.0.0+ "comes with the Iceberg included", so no extra jars are needed, and the Hive metastore acts as the Iceberg catalog — [Iceberg Hive quickstart](https://iceberg.apache.org/hive-quickstart/)
- Docker Hub lists a `standalone-metastore-4.2.0` tag — [Docker Hub apache/hive](https://hub.docker.com/r/apache/hive)

**Databricks (Community Edition retired; Free Edition)**
- Community Edition was retired on January 1, 2026. Users were told to migrate to Free Edition, and notebooks that were not migrated or exported cannot be recovered — [Databricks Community PSA](https://community.databricks.com/t5/announcements/psa-community-edition-retires-on-january-1-2026-move-to-the-free/td-p/141888); [Community thread on lost CE work](https://community.databricks.com/t5/databricks-free-edition-help/lost-my-entire-code-base-in-community-edition/td-p/144042)
- Free Edition limits from the official docs:
  - "Free Edition users only have access to serverless compute resources." Custom compute is not supported.
  - "One SQL warehouse, limited to a 2X-Small cluster size."
  - "Max of 5 concurrent job tasks per account."
  - "One active pipeline per pipeline type."
  - Outbound internet is restricted to trusted domains.
  - R and Scala are unsupported.
  - If you exceed the quota, compute shuts down "for the rest of the day."
  - "Free Edition accounts may not be used for commercial purposes."
  - Inactive accounts may be deleted.
  - Source: [Databricks docs: Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

**Open-source Delta Lake on local Spark**
- Setup: `pip install delta-spark==4.0.0`, set `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` and `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`, then call `configure_spark_with_delta_pip(builder).getOrCreate()` — [Delta Lake quickstart](https://docs.delta.io/latest/quick-start.html)
- Supported features include time travel ("Read older versions of data"), conditional update/delete/merge (upsert) with `MERGE INTO`, and streaming read and write. "The Delta Lake transaction log guarantees exactly-once processing" for streaming — [Delta Lake quickstart](https://docs.delta.io/latest/quick-start.html)
- The Delta release must match a compatible Spark/PySpark version. The quickstart points to a compatibility matrix rather than naming a version — [Delta Lake quickstart](https://docs.delta.io/latest/quick-start.html)

**Medallion fit**
- Databricks defines the medallion pattern as a recommended (not required) multi-hop design:
  - Bronze is raw landing, with fields often stored as string/VARIANT/binary to survive schema change.
  - Silver is cleansing, validation, deduplication and normalization.
  - Gold is business-facing, often aggregated datasets.
  - Source: [Databricks docs: medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)

**Amazon Redshift**
- Redshift Serverless offers a one-time $300 credit, usable within 90 days of sign-up, for accounts that have never used Redshift Serverless. It is not part of the AWS Free Tier. Regions without Serverless offer a two-month DC2.large provisioned trial instead — [AWS Redshift free trial](https://aws.amazon.com/redshift/free-trial/). A third-party site says 60 days, which conflicts with AWS's 90 days: [StackScored](https://www.stackscored.com/pricing/data-warehouse/redshift/). Trust the AWS page.

**Azure Synapse**
- No reliable current source on Synapse free-trial terms was found (see Gaps).

### Inferences
- **Data volume**: OULAD (~450 MB CSV, about 100–150 MB as Parquet) fits the BigQuery sandbox's 10 GiB lifetime storage and 1 TiB/month query budget many times over. The blockers are no DML, no streaming and the 60-day expiry, so data would be loaded in batch from the Gold layer (for example, Parquet loads). The sandbox suits a "cloud warehouse alternative" for serving the star schema to dashboards, not the streaming path.
- **Primary-store recommendation**: Delta Lake on local Spark meets the course's "data management technology" requirement (Delta Lake / lakehouse; the course list names "Databricks" and "Oracle lakehouse") with zero cost and full Docker reproducibility.
  - Iceberg + Hive Metastore is the closest open alternative and gives a real catalog shared by Spark and Hive SQL.
  - Hive itself is on the course's tech list by name. A Hive 4 metastore container plus Iceberg/Delta tables lets the report claim "Hive" for SQL access and metadata.
- **How Spark writes to each option** (from the docs above, except where noted):
  - Delta: `df.write.format("delta")`.
  - Iceberg via Hive catalog: `df.writeTo("catalog.db.tbl")` with Iceberg runtime jars.
  - Hive tables: `saveAsTable` with `enableHiveSupport()`.
  - BigQuery: the Google spark-bigquery-connector. Not verified in this session.
  - Redshift: JDBC or S3 + COPY. Not verified in this session.
- **Databricks Free Edition**:
  - Avoid it as the main platform. It is serverless-only, Scala is unsupported, internet egress is restricted (a local Kafka broker is unreachable), and daily quota shutdowns break demos.
  - It is acceptable as an "alternative managed lakehouse" benchmark run on the batch medallion jobs.
  - It is non-commercial use only, which is fine for coursework.
- **Dashboard SQL support**:
  - BigQuery and Redshift have native SQL plus BI connectors.
  - Hive offers JDBC via HiveServer2.
  - Local Delta/Iceberg tables need a SQL engine on top: Spark Thrift Server, Trino, or DuckDB's delta/iceberg extensions (the last is not verified this session). Alternatively, export Gold tables to PostgreSQL/DuckDB for the dashboard.
- **Redshift and Synapse**: low priority. Credits expire, setup is heavier, and they add no learning value beyond BigQuery for a 3-person team.

### Gaps
- BigQuery on-demand price per TiB after the free tier, active vs long-term storage pricing, and Storage Write API free ingestion: the pricing page could not be fetched. Recall-only figures (likely ~$6.25/TiB on-demand, 10 GiB free storage/month, 1 TiB free queries/month) are unverified and must be checked on cloud.google.com/bigquery/pricing before citing.
- Azure Synapse free-trial/credit terms (Azure free account $200/30 days is commonly cited but was not verified this session). Also whether Synapse is being de-emphasized in favor of Microsoft Fabric.
- No official confirmation of spark-bigquery-connector or Redshift connector versions for Spark 4.x.
- Iceberg standalone (non-Hive) catalog options (REST catalog, Hadoop catalog) were not researched.
- Databricks Free Edition storage limits and Kafka/streaming support are not stated on the limitations page.

## Spark Structured Streaming vs Apache Flink (and Kafka Streams)

### Takeaway
Spark Structured Streaming's default micro-batch engine gives exactly-once processing with ~100 ms best-case latency. It supports event-time windows and watermarks, and since the same DataFrame API serves batch and streaming, one PySpark codebase covers both the lakehouse and alerts. That is the decisive factor for a 3-person team replaying data by simulated day, where sub-second latency is irrelevant. Flink is the stronger true-streaming engine: record-at-a-time, lower latency, better handling of spikes and joins in peer-reviewed tests. That makes it the natural alternative to benchmark, though PyFlink adds a second runtime and API. Benchmarks are contested and partly vendor-authored.

### Cited Findings
**Spark processing model and guarantees (official docs, Spark 4.3.0 guide)**
- The default micro-batch engine "can achieve exactly-once guarantees but achieve latencies of ~100ms at best." Continuous processing (experimental, since Spark 2.3) "enables low (~1 ms) end-to-end latency with at-least-once fault-tolerance guarantees" — [Spark docs: Structured Streaming (continuous processing)](https://spark.apache.org/docs/latest/streaming/performance-tips.html)
- Continuous mode supports only map-like operations (select, map, filter, etc.). Aggregations are not supported, and sources and sinks are limited to Kafka/Rate and Kafka/Memory/Console. This statement is dated "As of Spark 2.4" in the current docs — [Spark docs](https://spark.apache.org/docs/latest/streaming/performance-tips.html)
- The Spark 4.3.0 docs navigation lists a separate "Real-time Mode" page, which was not fetched — [Spark docs](https://spark.apache.org/docs/latest/streaming/performance-tips.html)
- **Watermarks**: "For a specific window ending at time T, the engine will maintain state and allow late data to update the state until (max event time seen by the engine - late threshold > T)". Data later than the threshold may be dropped. Watermark-based state cleanup requires Append or Update output mode — [Spark Structured Streaming guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- **Sink guarantees**:
  - File sink: exactly-once.
  - Kafka sink: at-least-once.
  - Foreach sink: at-least-once.
  - "By default, foreachBatch provides only at-least-once write guarantees. However, you can use the batchId ... to deduplicate the output and get an exactly-once guarantee." foreachBatch can "reuse existing batch data sources" (e.g., a batch writer to a store without a streaming sink).
  - Source: [Spark guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- **State**: the RocksDB state store (`spark.sql.streaming.stateStore.providerClass = ...RocksDBStateStoreProvider`) keeps state in native memory and on local disk to avoid JVM GC pauses with millions of keys. `maxMemoryUsageMB` defaults to 500 and is a soft limit — [Spark guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)

**Flink exactly-once**
- Flink achieves end-to-end exactly-once with Kafka through a two-phase commit. Checkpoints act as the pre-commit, and the JobManager's checkpoint-complete callback triggers the commit. `TwoPhaseCommitSinkFunction` was introduced in Flink 1.4.0 — [Flink blog (2018), official](https://flink.apache.org/2018/02/28/an-overview-of-end-to-end-exactly-once-processing-in-apache-flink-with-apache-kafka-too/)
- PyFlink exposes an EXACTLY_ONCE Kafka producer semantic that commits Kafka transactions on checkpoint. This was documented for the older `FlinkKafkaProducer` API — [PyFlink API reference (readthedocs mirror)](https://pyflink-api-docs-test.readthedocs.io/en/latest/reference/pyflink.datastream/api/pyflink.datastream.connectors.kafka.Semantic.html)

**Peer-reviewed benchmark: Karimov et al., ICDE 2018** ([arXiv 1802.08496](https://arxiv.org/abs/1802.08496); PDF read in full)
- Authors and venue: Karimov, Rabl, Katsifodimos, Samarev, Heiskanen, Markl, "Benchmarking Distributed Stream Data Processing Systems," IEEE ICDE 2018, pp. 1507–1518.
- **Versions tested**: Storm 1.0.2, **Spark 2.0.1 (DStream API, not Structured Streaming)**, and Flink 1.1.3. The paper explicitly attributes part of Spark's overhead to "transferring data from Spark's block manager to DStream by creating RDDs."
- **Definitions**:
  - Event-time latency is "the interval between a tuple's event-time and its emission time from the SUT output operator."
  - Processing-time latency is "the interval between a tuple's ingestion time ... and its emission time."
  - Sustainable throughput is "the highest load of event traffic that a system can handle without exhibiting prolonged backpressure, i.e., without a continuously increasing event-time latency."
- **Windowed aggregation, throughput**: Flink was bounded by network bandwidth at 4+ nodes. Storm and Spark were comparable, with Storm ~8% higher.
- **Windowed aggregation, latency**: "Spark has a higher latency than Storm and Flink but it exhibits less variation" due to mini-batches.
- **Small clusters**: Spark "performs worse with less computing units (3- or less node) than Flink or Storm because it has blocking operators."
- **Skew**: Spark handled skewed data better through tree-reduce and tree-aggregate.
- **Fluctuating workloads**: "Spark and Flink have competitive behavior with windowed aggregations. However, for windowed joins, Flink can handle spikes better." Storm was the most susceptible.
- **Conclusion**: "each system has specific advantages and challenges."

**Vendor benchmarks (flag vendor bias)**
- **Databricks (2017)** ran the Yahoo Streaming Benchmark against Structured Streaming on Databricks Runtime, Flink and Kafka Streams. It claimed Structured Streaming outperforms Flink by up to 2× and Kafka Streams by 90×. Databricks also reported that changing ads-per-campaign caused "an order of magnitude drop in Flink's throughput." — [Databricks blog (vendor)](https://www.databricks.com/blog/2017/10/11/benchmarking-structured-streaming-on-databricks-runtime-against-state-of-the-art-streaming-systems.html); the associated paper is Armbrust et al., SIGMOD 2018 [Structured Streaming paper](https://www.cs.berkeley.edu/~alig/papers/structuredstreaming.pdf)
- **Ververica rebuttal**: Ververica (data Artisans, Flink's original company, also a vendor) disputed the result, stating that object reuse was disabled in Flink in Databricks' setup, and re-ran on Flink 1.2.1 — [Ververica blog "Curious Case of the Broken Benchmark" (vendor)](https://ververica.com/blog/curious-case-broken-benchmark-revisiting-apache-flink-vs-databricks-runtime). The page could not be fetched with its numbers this session; the claim comes from search snippets.

**Kafka Streams**
- In the Databricks benchmark, Kafka Streams required input data to be persisted to Kafka first, since it is a library tightly coupled to Kafka topics — [Databricks blog (vendor)](https://www.databricks.com/blog/2017/10/11/benchmarking-structured-streaming-on-databricks-runtime-against-state-of-the-art-streaming-systems.html)

### Inferences
- **Benchmarks are dated.** Karimov et al. tested Spark DStreams (Spark 2.0), not Structured Streaming, so their Spark latency results are not directly transferable to Structured Streaming in Spark 3.5/4.x. Cite it for methodology (event-time vs processing-time latency, sustainable throughput) and for the qualitative micro-batch vs record-at-a-time distinction.
- **Use the methodology in the evaluation chapter.** Measuring event-time latency (alert emit time minus simulated event time) and sustainable throughput (max replay rate without growing lag) for the Kafka→Spark→Cassandra path is a clean, citable evaluation design.
- **Latency is not a deciding factor.** OULAD clickstream is daily-granular (each row is a student/day/site click count), so replay "by simulated day" makes sub-second latency meaningless. Event-time windows over simulated days, with watermarks, are what matter, and both engines support them.
- **Exactly-once into Cassandra.** Use foreachBatch with idempotent upserts. Cassandra writes are upserts by primary key, so replaying a micro-batch overwrites the same rows. This gives effective exactly-once without transactions.
- **Language support.** Kafka Streams is Java/Scala-only and is not a good fit for a Python team. It is worth mentioning only briefly as an alternative.
- **Flink as alternative.** Implementing the same windowed-engagement job in PyFlink (Table API/SQL with `WATERMARK FOR`) is a credible "alternative processing solution" to benchmark against Spark. The cost is one extra JVM service (JobManager + TaskManager) in Docker.

### Gaps
- Spark "Real-time Mode" (listed in Spark 4.3 docs) was not read. Its latency guarantees and supported operators are unknown.
- Did not fetch Flink official docs on watermarks/PyFlink Table API, or the current `KafkaSink` delivery-guarantee option.
- Ververica rebuttal numbers were not retrieved. The Yahoo Streaming Benchmark original (Chintapalli et al., IPDPSW 2016) was found only as a citation inside Karimov et al.
- No recent (2023–2026) peer-reviewed Spark Structured Streaming vs Flink benchmark was found in this session.

## Cassandra as serving store, and alternatives (Redis, MongoDB, PostgreSQL, ScyllaDB)

### Takeaway
Cassandra fits a write-heavy, key-lookup alert store if tables are designed query-first: one table per query, a partition key such as (module, presentation) or student_id, and clustering by date. It has a maintained Spark connector (3.5.1 for Spark 3.5) usable from PySpark. At OULAD scale (~32k students), PostgreSQL or Redis would serve alerts just as well. The justification for Cassandra is the course requirement and the horizontal-write-scale story, not raw necessity.

### Cited Findings
- "In Cassandra, data modeling is query-driven." Each query is backed by its own table, so "data is duplicated across multiple tables". "Joins are not supported in Cassandra so all required fields (columns) must be grouped together." "Cassandra does not support relational data modeling" — [Cassandra docs: data modeling intro (5.0)](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/intro.html)
- "A partition key is used to partition data among the nodes" using "a variant of consistent hashing". "Keeping the number of partitions read for a query to a minimum is also important". The clustering key is "used for sorting within a partition," which makes retrieval of adjacent data efficient — [Cassandra data modeling docs](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/intro.html)
- The Spark Cassandra Connector exposes Cassandra tables as RDDs/Datasets/DataFrames, writes DataFrames back, pushes down CQL WHERE filters, and is usable from Python. Compatibility:
  - Latest production release 3.5.1: Spark 3.5, Cassandra 2.1.5+ through 5.0, Scala 2.12/2.13.
  - 3.4 targets Spark 3.4.
  - The README does not list a Structured Streaming sink, only a "Spark Streaming with Cassandra" doc.
  - Source: [apache/cassandra-spark-connector README](https://github.com/apache/cassandra-spark-connector)
- Spark's foreachBatch allows using batch writers (such as the connector's DataFrame writer) on each micro-batch — [Spark Structured Streaming guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)

### Inferences
- **No Spark 4.x connector in the README.** The compatibility table tops out at Spark 3.5, so the team should **pin Spark 3.5.x** if it uses the Cassandra connector, unless a newer connector release is confirmed. Delta Lake 4.0.0 targets Spark 4.x, so with Spark 3.5 the team needs a Delta 3.x release (check the Delta compatibility matrix). This version coupling is a real pitfall.
- **Suggested query-first tables** (design inference):
  - `alerts_by_course (code_module, code_presentation) PRIMARY KEY ((code_module, code_presentation), sim_date, id_student)` for the instructor dashboard.
  - `engagement_by_student ((id_student), sim_date)` for the per-student view.
  - Denormalize risk level and module info into both.
- **Alternatives** (no sources fetched this session; general knowledge, to be verified before citing):
  - **Redis**: lowest latency for "current alert per student". Weak for historical range queries and durability.
  - **PostgreSQL**: simplest, and also good for star-schema dashboards. It loses the horizontal-write-scale argument but would easily handle OULAD volume.
  - **MongoDB**: flexible documents with secondary indexes. Less aligned with the course list.
  - **ScyllaDB**: CQL-compatible Cassandra rewrite in C++ claiming higher per-node throughput. These claims are vendor-authored.
  - Any of these could be the "alternative serving solution" compared in the report.

### Gaps
- No primary-source benchmarks found this session for Cassandra vs Redis/MongoDB/PostgreSQL/ScyllaDB write throughput and latency. YCSB (Cooper et al., SoCC 2010) is the standard citation to look up.
- Spark Cassandra Connector support for Spark 4.x is unconfirmed.
- Cassandra official write-path documentation (commit log, memtable, SSTable) was not fetched.

## Single-node baseline alternative (DuckDB / PostgreSQL) and the "COST" argument

### Takeaway
There is strong citable support for benchmarking a single-node DuckDB (or PostgreSQL) pipeline against the Spark cluster design. McSherry et al. showed many distributed systems need hundreds of cores to beat one competent thread. Industry evidence says most analytical datasets and queries are small. Independent TPC-H studies find DuckDB beats Spark on data that fits one machine. Frame it as "Alternative B: single-node analytical engine" and evaluate correctness parity, runtime, resource use and operational complexity, while acknowledging Spark's advantage in scale-out and streaming.

### Cited Findings
- McSherry, Isard, Murray, "Scalability! But at what COST?", HotOS XV, May 2015, defines COST as the "Configuration that Outperforms a Single Thread". Surveying SOSP/OSDI systems, they found many "have either a surprisingly large COST, often hundreds of cores, or simply underperform one thread for all of their reported configurations" — [USENIX HotOS'15](https://www.usenix.org/conference/hotos15/workshop-program/presentation/mcsherry)
- Secondhand (course slides, not the paper): Naiad COST 16 cores, GraphLab 512 cores, GraphX unbounded on PageRank — [MIT 6.506 lecture slides](https://jshun.csail.mit.edu/6506-f25/lectures/lecture9-1.pdf). Verify against the paper before citing.
- Jordan Tigani, "Big Data is Dead" (ca. 2023). Author is MotherDuck CEO and a founding BigQuery engineer, so the piece is **vendor-interested**. Claims:
  - "the vast majority of customers had less than a terabyte of data in total data storage".
  - In high-spend BigQuery customers, "90% of queries processed less than 100 MB of data".
  - Analysts suggested ~100 GB as a typical warehouse order of magnitude.
  - A standard cloud instance offers 64 cores / 256 GB RAM.
  - Source: [MotherDuck blog (vendor)](https://motherduck.com/blog/big-data-is-dead/)
- Coiled's TPC-H study found that for data fitting a single VM, "Dask and DuckDB usually outperform Spark and Polars", and that DuckDB "can't scale beyond a single VM". Coiled sells Dask hosting, so the study is **vendor-authored** — [Coiled TPC-H blog](https://docs.coiled.io/blog/tpch)
- A single-benchmark laptop test (16 GB RAM, count-distinct on Parquet) reported DuckDB beating Spark "by several orders of magnitude". The author notes it is one test with no joins — [DataExpert blog](https://blog.dataexpert.io/p/duckdb-can-be-100x-faster-than-spark)

### Inferences
- **Fits on one machine.** OULAD (~450 MB raw) is roughly 3–4 orders of magnitude below the ~1 TB "big data" threshold implied by Tigani. DuckDB will almost certainly build the full star schema faster than local Spark, because of JVM startup and shuffle overhead.
- **Report the result honestly.** This is a strong, honest "alternative solution" result for the report. The Spark design is justified by the streaming path, extensibility to multi-institution scale, and the course's learning objectives, not by OULAD's size.
- **Strengthening the argument.** Optionally scale OULAD synthetically (e.g., ×10, ×50 by duplicating presentations with new student IDs) to show where, or whether, Spark overtakes DuckDB on the laptop. This applies COST thinking directly.
- **Evaluation criteria**:
  - Identical Gold-table row counts and aggregates (correctness).
  - Wall-clock time per stage.
  - Peak RAM.
  - Lines of code.
  - Number of services to operate.

### Gaps
- The full McSherry paper was not read. Exact hardware (the commonly cited "laptop" single thread) and dataset sizes (Twitter/uk-2007 graphs) are unverified.
- DuckDB's own official benchmark pages (duckdb.org, DuckDB Labs/H2O db-benchmark) were not fetched.
- No peer-reviewed DuckDB-vs-Spark comparison was found. Raasveldt & Mühleisen's DuckDB papers (SIGMOD 2019 demo, CIDR 2020) are the canonical citations for DuckDB itself.

## Medallion, Lambda and Kappa architecture definitions

### Takeaway
Medallion (Bronze/Silver/Gold) is a Databricks-documented data-quality layering pattern. Lambda (Marz) runs parallel batch and speed layers merged at serving. Kappa (Kreps, 2014) replaces the batch layer with reprocessing from a replayable log. The planned design (Kafka-replayed stream to Cassandra plus Spark batch medallion) is Lambda-like. Because Spark Structured Streaming and batch share one API, the team can argue it reduces Lambda's "two codebases" cost, or could run Kappa-style by replaying Kafka for the lakehouse too.

### Cited Findings
- **Medallion**: Databricks calls it "a data design pattern used to organize data logically", also called a "multi-hop" architecture.
  - Bronze holds raw ingested data without cleanup or validation.
  - Silver holds cleansed, validated, deduplicated data.
  - Gold holds business-level, often aggregated data organized around business functions.
  - It is presented as a recommended best practice, not a requirement.
  - Source: [Databricks docs: What is the medallion lakehouse architecture?](https://docs.databricks.com/aws/en/lakehouse/medallion) (vendor-originated term)
- **Kappa**: Jay Kreps, "Questioning the Lambda Architecture," O'Reilly Radar, July 2014. He accepts Lambda's ideas of immutable input and reprocessing, but argues that maintaining the same logic in both batch and streaming systems is the main problem. He proposes using only a stream processor plus a replayable log (Kafka) and reprocessing by replaying the log. This became known as "Kappa" — [O'Reilly (original)](https://www.oreilly.com/ideas/questioning-the-lambda-architecture); [archived copy](https://webarchive.library.unt.edu/web/20170117163041mp_/http://radar.oreilly.com/2014/07/questioning-the-lambda-architecture.html); [InfoQ coverage, 2014](https://www.infoq.com/news/2014/09/lambda-architecture-questions)
- **Lambda**: Lambda architecture is attributed to Nathan Marz. It has a batch layer (immutable master dataset, recomputed views), a speed layer (real-time incremental views) and a serving layer. The canonical book is Marz & Warren, *Big Data: Principles and best practices of scalable realtime data systems*, Manning 2015 — [Wikipedia: Lambda architecture](https://www.Wikipedia.org/wiki/Lambda_architecture) (secondary source; cite the book directly in the report)

### Inferences
- **Where the architectures differ.** In the report, contrast Medallion (an organization of storage by quality) with Lambda/Kappa (an organization of compute paths by latency). They are orthogonal, and the design uses both.
- **Kappa as an alternative.** A Kappa-style variant has the Spark streaming job also write Bronze/Silver Delta tables directly from Kafka, with Gold built incrementally. This is a legitimate alternative architecture to describe and compare.

### Gaps
- Marz's original 2011 blog post "How to beat the CAP theorem" and the Manning book were not fetched. The Lambda definition here rests on a secondary source.
- The full text of Kreps's essay was not fetched. Quotes are paraphrased from coverage.

## Resource needs for Kafka + Spark + Cassandra in Docker on a 16 GB laptop; pitfalls

### Takeaway
The stack can fit on 16 GB only if every JVM's heap is pinned explicitly. Cassandra's default heap auto-sizes to about 1/4 of host RAM, and OOM-killed containers (exit 137) are the most common failure. Version coupling (Spark ↔ Cassandra connector ↔ Delta) is the second major pitfall.

### Cited Findings
- Cassandra's `cassandra-env.sh` defaults the heap to roughly a quarter of available RAM. Containers that exit with code 137 and no logs are typically OOM-killed; check `docker inspect` for `OOMKilled: true` — [docker-library/cassandra issue #144](https://github.com/docker-library/cassandra/issues/144); [StackOverflow archive](https://kiwix.lema.org/stackoverflow.com_en_all_2023-11/questions/69689801/how-to-find-cassandra-startup-failure-cause)
- Users fixed Cassandra container startup by setting `MAX_HEAP_SIZE=1024M` and `HEAP_NEWSIZE=600M` (another CI example used 2048m/512m) — [docker-library/cassandra issue #172](https://github.com/docker-library/cassandra/issues/172); [CircleCI discussion](https://discuss.circleci.com/t/how-do-you-use-cassandra-with-circleci/29345)
- Setting heap via `JVM_OPTS` can break `nodetool` with conflicting heap flags — [docker-library/cassandra issue](https://github.com/docker-library/cassandra/issues/144)
- When a container memory limit is set, size the JVM heap at ~60–70% of the limit to leave room for native memory — [Red Hat Bugzilla 1370654](https://bugzilla.redhat.com/show_bug.cgi?id=1370654)
- The Spark RocksDB state store memory cap (`maxMemoryUsageMB`, default 500) is a soft limit and can be exceeded temporarily — [Spark guide](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- The Cassandra connector's latest compatibility is Spark 3.5 — [connector README](https://github.com/apache/cassandra-spark-connector). Delta 4.0.0 is documented in the current quickstart — [Delta quickstart](https://docs.delta.io/latest/quick-start.html)

### Inferences
- **Indicative budget** (synthesis, not from a single source):
  - Kafka in KRaft mode, single broker (no ZooKeeper): ~1–1.5 GB with heap ~512 MB–1 GB.
  - Cassandra single node: MAX_HEAP 1–2 GB, container ~2.5–3 GB.
  - Spark in local[*] mode or 1 master + 1 worker: driver/executor ~2–4 GB total.
  - Hive Metastore + Postgres (optional): ~1 GB.
  - Dashboard/app: ~0.5–1 GB.
  - Total: ~7–10 GB, leaving headroom for the OS and IDE on 16 GB.
  - Running Flink as well concurrently (for the benchmark) adds ~1.5–2 GB. Run the alternatives one at a time.
- **Other pitfalls to plan for**:
  - Docker Desktop VM memory caps on macOS/Windows (Linux has none).
  - Kafka advertised.listeners misconfiguration between host and containers.
  - Spark package downloads (`--packages`) needing internet on first run.
  - Checkpoint directories must persist across restarts for exactly-once.
  - Cassandra takes 30–60 s to accept CQL, so add healthchecks/`depends_on: condition: service_healthy`.
  - Time zones and event-time column types when replaying "simulated days" (OULAD `date` is an integer day offset relative to module start, so convert to a synthetic timestamp).

### Gaps
- No official Kafka or Spark memory-sizing guidance for laptops was retrieved. The budget above is an inference to be validated by measuring `docker stats` during runs, which can itself be reported in the evaluation chapter.
- Kafka KRaft single-node Docker resource defaults (apache/kafka image) were not verified this session.
