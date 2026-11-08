# Methods for Evaluating a Data Engineering Solution and Its Data-Driven Application (OULAD; Kafka + Spark batch/Structured Streaming + Cassandra + warehouse; alternatives Flink and single-node DuckDB/Postgres)

Scope note: this file covers the methodology for the evaluation chapter only: data correctness, performance of the DE solution, and how well the application supports data exploitation. Each claim cites the page it came from. Claims I could not verify in this session are listed under "Gaps".

---

## 1. Data quality dimensions: standard definitions (ISO/IEC 25012, DAMA, Wang & Strong 1996)

### Takeaway
Three references give the vocabulary. ISO/IEC 25012 defines accuracy, completeness and consistency, and splits quality into "inherent" and "system-dependent". DAMA UK (2013) gives the six practical dimensions: completeness, uniqueness, timeliness, validity, accuracy, consistency. Wang & Strong (1996) ground quality in the consumer's view, as intrinsic, contextual, representational and accessibility quality. Deequ (Schelter et al. 2018) turns several of these dimensions into computable ratios that can be reported as numbers.

### Cited Findings
- ISO/IEC 25012 **Accuracy**: the degree to which data has attributes that "correctly represent the true value" of the intended attribute in a specific context of use. It has two aspects, syntactic accuracy and semantic accuracy. — [iso25000.com: ISO/IEC 25012](https://iso25000.com/en/iso-25000-standards/iso-25012)
- ISO/IEC 25012 **Completeness**: the degree to which data about an entity "has values for all expected attributes and related entity instances" in a specific context of use. — [iso25000.com: ISO/IEC 25012](https://iso25000.com/en/iso-25000-standards/iso-25012)
- ISO/IEC 25012 **Consistency**: the degree to which data is "free from contradiction and are coherent with other data" in a specific context of use. — [iso25000.com: ISO/IEC 25012](https://iso25000.com/en/iso-25000-standards/iso-25012)
- ISO/IEC 25012 separates **Inherent** data quality (the intrinsic potential of the data: domain values, restrictions, relationships, metadata) from **System-dependent** data quality (the degree to which quality "is reached and preserved within a computer system", which depends on hardware and software). Credibility, Currentness and Accessibility are also named as characteristics. The standard has 15 characteristics in total, but the public page shows the full list only as an image. — [iso25000.com: ISO/IEC 25012](https://iso25000.com/en/iso-25000-standards/iso-25012)
- DAMA UK's working-group paper "The Six Primary Dimensions for Data Quality Assessment" (October 2013) names **completeness, uniqueness, timeliness, validity, accuracy, consistency**. The UK Government Data Quality Framework (2020) adopts the same six. — [DAMA UK paper (third-party-hosted PDF)](https://joelbth.codeberg.page/community-notices/dama-quality-dimensions.pdf); summary in [TMAP: Data Quality](https://www.tmap.net/node/760)
- TMAP's method, based on the DAMA paper: identify critical data items, choose dimensions and weightings, define good/bad thresholds, then score each dimension. Timeliness is the one dimension that cannot be applied to source data the way the others can. — [TMAP: Data Quality](https://www.tmap.net/node/760)
- A secondary glossary says DAMA-DMBOK's 2024 revision adds "currency" as a dimension. This is unverified against dama.org. — [altss.com glossary](https://altss.com/glossary/data-quality-dimensions)
- Wang & Strong (1996), "Beyond Accuracy: What Data Quality Means to Data Consumers," *J. Management Information Systems* 12(4):5–33, DOI 10.1080/07421222.1996.11518099. The framework was derived empirically from data consumers and has four categories: **intrinsic** (data has quality in its own right), **contextual** (quality judged relative to the task at hand), **representational** and **accessibility** (the role of systems in presenting and providing data). — [UCL record](https://verdi.cs.ucl.ac.uk/constructDB/publications/wang-accuracy-1996.html); [MIT TDQM copy](https://web.mit.edu/tdqm/www/tdqmpub/beyondaccuracy_files/beyondaccuracy.html); [Scilit](https://scilit.com/publications/b4574984336ed47c9e9bdd7730289654)
- Deequ paper definitions, based on prior DQ literature:
  - **Completeness**: "the degree to which an entity includes data required to describe a real-world object." It is measured only where the attribute is applicable.
  - **Consistency**: "the degree to which a set of semantic rules are violated." It covers intra-relation constraints (types, numeric intervals, categorical sets, multi-column rules) and inter-relation constraints (e.g. a customerId must exist in a reference table).
  - **Accuracy**: syntactic accuracy (value vs. definition domain) and semantic accuracy (value vs. real world).

  — [Schelter et al., PVLDB 11(12), 2018](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf)

### Inferences
- A practical framing for the report: use the **DAMA six** as the operational checklist, cite **ISO/IEC 25012** for formal definitions, and use **Wang & Strong's "contextual" category** to argue that timeliness and fitness for each business requirement are judged per requirement (e.g. at-risk alerts need fresher data than term-level reports).
- The ISO inherent vs. system-dependent split maps onto the report's structure. Inherent quality applies to the OULAD source CSVs (source profiling). System-dependent quality covers whether Kafka→Spark→Cassandra/warehouse **preserved** that quality (reconciliation tests).

### Gaps
- I could not see the exact per-dimension wording of the DAMA UK 2013 paper (only its first pages loaded), and the PDF found is hosted by a third party, not DAMA.
- I could not retrieve the full list of 15 ISO/IEC 25012 characteristics or their inherent/system-dependent assignment as text. The standard itself is paywalled.
- I did not fetch Batini et al. 2009 (ACM CSUR, "Methodologies for data quality assessment and improvement"), which Deequ cites. Verify it before citing.

---

## 2. Practical data-correctness testing (reconciliation, PK uniqueness, referential integrity, domain/range, nulls; Great Expectations, dbt, Deequ, Soda; streaming vs. batch)

### Takeaway
"Unit tests for data" is the established practice: declarative constraints evaluated on each dataset, and the pipeline fails or warns when one is violated. Deequ (on Spark) supplies ratio metrics (Completeness, Uniqueness, Distinctness, Compliance, Size). dbt supplies the four generic tests unique / not_null / accepted_values / relationships, plus singular SQL tests that return the failing rows. Streaming results can be checked by recomputing the same aggregates in batch from the replayable Kafka log. Exactness depends on the sink guarantee: Spark's Kafka/foreach sinks are at-least-once, and foreachBatch needs batchId-based deduplication.

### Cited Findings
- Deequ: "a declarative API, which combines common quality constraints with user-defined validation code, and thereby enables 'unit tests' for data". It runs on Apache Spark, supports **incremental validation on growing datasets**, and runs **anomaly detection** on the history of quality metrics. — [Schelter et al. 2018, PVLDB 11(12):1781–1794, DOI 10.14778/3229863.3229867](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf); [Amazon Science listing](https://www.amazon.science/publications/automating-large-scale-data-quality-verification)
- Full Deequ author list: Sebastian Schelter, Dustin Lange, Philipp Schmidt, Meltem Celikel, Felix Biessmann, Andreas Grafberger. — [Amazon Science / dblp search result](https://www.amazon.science/publications/automating-large-scale-data-quality-verification)
- Deequ formulas, with D a dataset of N records, c_v the count of value v, and V the set of distinct values:
  - **Completeness** = |{d : d(col) ≠ null}| / N
  - **Compliance** (ratio of records satisfying predicate p) = |{d : p(d)}| / N
  - **Uniqueness** = |{v ∈ V : c_v = 1}| / |V|
  - **Distinctness** = |V| / N
  - **Size** = N
  - Summary statistics: Minimum, Maximum, Mean, StandardDeviation, Histogram, Entropy, Correlation, MutualInformation

  The paper's example checks: `Completeness("title") == 1.0`, `Compliance("count >= 0") == 1.0`, `Compliance("priority IN ('hi','lo')") == 1.0`, `Uniqueness("customerId", ...)`. — [Schelter et al. 2018](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf)
- dbt's built-in generic data tests:
  - `unique`: no duplicate values.
  - `not_null`: no nulls.
  - `accepted_values`: every value is in a supplied list.
  - `relationships`: every value exists in a column of another model, i.e. referential integrity.

  A **singular test** is a `.sql` file whose `select` returns the **failing rows**; zero rows means a pass. `severity: warn|error` and `error_if`/`warn_if` thresholds are configurable. — [dbt docs: Data tests](https://docs.getdbt.com/docs/build/data-tests)
- Spark Structured Streaming fault-tolerance matrix:
  - File, Kafka and Rate sources are fault-tolerant. The Socket source "should be used only for testing as this does not provide end-to-end fault-tolerance guarantees."
  - The File sink is exactly-once. Kafka and Foreach sinks are at-least-once.
  - foreachBatch is at-least-once by default. Its `batchId` can be used to deduplicate output and get exactly-once behavior.

  — [Spark docs: Structured Streaming APIs on DataFrames and Datasets](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- OULAD reference sizes, usable as **control totals** for source-to-target reconciliation: 22 module-presentations, 32,593 registered students, and 10,655,280 daily-summary clickstream entries (studentVle). License CC-BY 4.0. — [Kuzilek, Hlosta & Zdrahal 2017, *Scientific Data* 4:170171, DOI 10.1038/sdata.2017.171](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676); [OU Analyse dataset page](https://analyse.kmi.open.ac.uk/open-dataset). The UCI listing describes it differently ("seven selected courses", ">30000 students"), so the paper is the authoritative count. — [UCI](https://archive.ics.uci.edu/dataset/349)

### Inferences
These are proposed checks for the OULAD pipeline, built from the methods above. Expected values must be confirmed against the actual files in `dataset/`.
- **Source-to-target reconciliation (each layer: raw → Kafka topic → Spark output → Cassandra/warehouse):**
  - Row counts per table and per (code_module, code_presentation) partition.
  - Control totals such as SUM(sum_click) per module-presentation, COUNT(DISTINCT id_student), and SUM(score).
  - An order-independent hash checksum per partition, e.g. sum or xor of hash(row) over canonicalised columns.
  - Report each as expected vs. actual vs. difference.
- **Uniqueness / PK:**
  - studentInfo key (code_module, code_presentation, id_student) is unique.
  - assessments.id_assessment and vle.id_site are unique.
  - Deequ `Uniqueness == 1.0` or dbt `unique`.
- **Referential integrity:**
  - studentAssessment.id_assessment → assessments.
  - studentVle.id_site → vle.
  - studentVle/studentAssessment (id_student, module, presentation) → studentRegistration/studentInfo.
  - Use dbt `relationships` or an anti-join count that must be 0.
- **Domain / range (validity):**
  - score between 0 and 100.
  - final_result in its categorical set.
  - sum_click > 0.
  - Dates (days relative to module start) within plausible bounds.
  - Use dbt `accepted_values` and Deequ `Compliance`.
- **Completeness / null handling:**
  - Report Deequ-style completeness per column before and after cleaning.
  - State the rule for each known-null field (imputed, flagged, or excluded) so the report shows what cleaning changed.
- **Streaming vs. batch equivalence:**
  - Replay the same Kafka topic from the earliest offset.
  - Compute windowed aggregates (e.g. clicks per student per day/week) once with Structured Streaming into Cassandra and once with a Spark batch job over the same raw files.
  - Full-outer-join on the key and report mismatching keys, the max absolute difference, and the match rate. The target is 100% after the watermark closes.
  - Because the Kafka/foreach sinks are at-least-once, writing to Cassandra as **idempotent upserts by primary key** (or deduplicating by batchId) is what makes the equality hold under restarts. A useful experiment is to kill and restart the streaming job mid-run and re-run the comparison.
- **Same checks on the alternatives:** run the identical check suite against the Flink output and the DuckDB/Postgres baseline. Correctness is the precondition before any performance comparison (see Raasveldt et al., Section 4, "incorrect results").
- Laptop feasibility: Deequ (via PyDeequ) runs inside the existing Spark job. dbt-duckdb or dbt-postgres covers the warehouse/baseline. Hand-written SQL assertions are an acceptable fallback.

### Gaps
- I did not fetch Great Expectations or Soda (SodaCL) docs. Their expectation/check names (e.g. `expect_column_values_to_be_unique`, `expect_column_values_to_be_between`, SodaCL `duplicate_count`, `missing_count`, `invalid_count`) are from background knowledge only. Verify them against the current docs before citing.
- I found no peer-reviewed paper on "streaming vs. batch recomputation" reconciliation as a named method. The procedure above is an inference built from the Spark fault-tolerance semantics and from the reconciliation practice.
- I did not verify the exact field names of Spark's `StreamingQueryProgress` (the docs page was truncated before the monitoring section).

---

## 3. Data leakage / point-in-time correctness in feature pipelines

### Takeaway
Leakage is information about the target that would not be legitimately available at prediction time (Kaufman et al. 2012). Feature stores prevent it with point-in-time ("as-of") joins: each training row gets only feature values timestamped at or before its own reference time. A second, subtler guard filters on the record's *creation* time, so values backfilled later are excluded.

### Cited Findings
- Kaufman, Rosset, Perlich & Stitelman, "Leakage in Data Mining: Formulation, Detection, and Avoidance," *ACM TKDD* 6(4), Dec 2012, DOI 10.1145/2382577.2382579. An earlier version appeared at KDD 2011.
  - Leakage is "the introduction of information about the data mining target that should not be legitimately available to mine from."
  - Proposed avoidance: data management plus a **"learn-predict separation"**.
  - The paper also gives several detection methods for cases where the modeler does not control data collection, and a causal-graph view of leakage.

  — [DOI](https://www.doi.org/10.1145/2382577.2382579); [PDF copy, UMass Boston](https://www.cs.umb.edu:443/~ding/history/470_670_fall_2011/papers/cs670_Tran_PreferredPaper_LeakingInDataMining.pdf)
- Feast point-in-time joins: each `entity_df` row has an entity key and a timestamp, and Feast "will scan backward in time from the entity dataframe timestamp". TTL caps the look-back relative to each row's timestamp, and rows with no value inside the window come back unjoined. By default only the event timestamp constrains the join, so a value backfilled or corrected later can still leak in. `filter_by_created_timestamp=True` adds `created_timestamp <= entity_timestamp`. — [Feast docs: Point-in-time joins](https://docs.feast.dev/getting-started/concepts/point-in-time-joins)
- OULAD early-warning context: most students who fail withdraw in the first weeks, which motivates early detection. Ouroboros (Hlosta, Zdráhal & Zendulka, LAK '17, pp. 6–15, DOI 10.1145/3027385.3027449) trains models on the **currently running** presentation using only already-submitted assessments, and explicitly handles class imbalance in both training and test sets. — [CORE full text](https://core.ac.uk/download/83955564.pdf); [dblp](https://dblp1.uni-trier.de/rec/conf/lak/HlostaZZ17.html)

### Inferences
Proposed leakage tests for OULAD:
- **Cut-off-day features:** for prediction at day *t* of a presentation, every feature row must satisfy `date ≤ t` (studentVle.date, studentAssessment.date_submitted). Assert `max(feature_source_date) ≤ t` per training row. The test fails if any row violates it.
- **Exclude post-outcome fields:**
  - `final_result` must never feed a feature.
  - `date_unregistration` is only allowed if it is ≤ *t*. Otherwise it leaks withdrawal directly.
  - Assessment scores are only allowed for assessments with `date_submitted ≤ t`.
- **Temporal split:** train on earlier presentations (e.g. 2013B/2013J) and test on later ones (2014B/2014J), mirroring Kaufman's learn-predict separation. A random split mixes cohorts and should be reported only as a contrast.
- **Leakage sanity check:** an implausibly high AUC at very early *t* is a red flag. Run a "feature-shuffle/oracle" ablation: drop each suspicious feature and observe the AUC change.
- **Streaming/batch feature parity (training-serving skew):** the streaming features written to Cassandra for day *t* should equal the batch as-of features for day *t*. This reuses the Section 2 equivalence test.

### Gaps
- I did not find a peer-reviewed paper that specifically benchmarks point-in-time correctness testing in feature stores. The Feast docs are vendor documentation.
- I did not verify specific OULAD leakage pitfalls (e.g. `date_unregistration`) in a published source. They are inferred from the dataset schema.

---

## 4. Stream processing performance: latency, sustainable throughput, backpressure, and benchmark methodology

### Takeaway
Use the Karimov et al. (ICDE 2018) definitions:
- **event-time latency**: generation timestamp → output emission. It includes queueing.
- **processing-time latency**: ingestion → emission.
- **sustainable throughput**: the highest input rate without continuously growing event-time latency.

Measure from outside the system under test, with a warm-up excluded, and report distributions (avg/min/max/p90/p95/p99). The Yahoo Streaming Benchmark reports p99 latency vs. throughput. van Dongen & Van den Poel (TPDS 2020) and ShuffleBench (ICPE 2024) consistently find that Spark Structured Streaming's micro-batches give high throughput at higher latency, while Flink sustains the highest throughput under tight latency targets.

### Cited Findings
- Karimov, Rabl, Katsifodimos, Samarev, Heiskanen, Markl, "Benchmarking Distributed Stream Data Processing Systems," ICDE 2018, pp. 1507–1518 (arXiv:1802.08496). Contributions: latency/throughput definitions for stateful operators, separation of the driver from the system under test (SUT), and a framework for sustainable performance. — [arXiv](https://arxiv.org/abs/1802.08496); [IEEE Xplore](https://ieeexplore.ieee.org/document/8509390)
- Definitions from the paper's text:
  - **Event-time latency**: "the interval between a tuple's event-time and its emission time from the SUT output operator."
  - **Processing-time latency**: "the interval between a tuple's ingestion time ... and its emission time from the SUT output operator."
  - Processing-time latency is part of event-time latency. Not clearly separating the two "leads to the coordinated omission problem" (queueing time is ignored), which causes "significant underestimation of latencies."

  — [Karimov et al. 2018 (arXiv PDF)](https://arxiv.org/pdf/1802.08496)
- **Sustainable throughput**: "the highest load of event traffic that a system can handle without exhibiting prolonged backpressure, i.e., without a continuously increasing event-time latency." Procedure: start with a very high generation rate and decrease it until the system can sustain it. A bounded queue is allowed as long as it does not grow continuously. — [Karimov et al. 2018](https://arxiv.org/pdf/1802.08496)
- Methodology details:
  - The data generator timestamps each event at generation, at a constant rate.
  - An in-memory queue sits between generator and SUT to absorb fluctuations such as GC and network effects.
  - Throughput is measured at the queues and latency at the sink, outside the SUT, because systems define latency and throughput differently internally.
  - No driver runs on SUT machines.
  - 25% of the input is used as warm-up.
  - Results are reported as avg, min, max and quantiles (90, 95, 99).

  — [Karimov et al. 2018](https://arxiv.org/pdf/1802.08496)
- Karimov et al. argue that letting systems ingest at maximum rate (as some prior work did) misrepresents performance, and that sustainable throughput "is a more representative metric which takes into account the latency of a system." — [Karimov et al. 2018](https://arxiv.org/pdf/1802.08496)
- Yahoo Streaming Benchmark (Chintapalli et al., "Benchmarking Streaming Computation Engines: Storm, Flink and Spark Streaming," IEEE IPDPSW 2016, pp. 1789–1792): a full pipeline using **Kafka and Redis** to mimic production, with results reported as **99th-percentile latency vs. throughput**. Yahoo's blog reported that Spark Streaming 1.5.1 supports high throughput at relatively higher latency. — [Yahoo engineering blog](https://developer.yahoo.com/blogs/135370591481/); [catalog record](https://aminer.org/pub/57d063d8ac44367354293482/benchmarking-streaming-computation-engines-storm-flink-and-spark-streaming); code: github.com/yahoo/streaming-benchmarks
- van Dongen & Van den Poel, "Evaluation of Stream Processing Frameworks," *IEEE TPDS* 31(8):1845–1858, 2020, DOI 10.1109/TPDS.2020.2978480.
  - Setup: Flink, Kafka Streams, Spark Streaming and **Structured Streaming** across four workloads, analysing latency, throughput and resource consumption together. A single Kafka broker was used so that latency measurements are accurate.
  - Micro-batch latency drawbacks are clearest in stateless operations.
  - Structured Streaming reaches very high throughput at the cost of higher latency.
  - Under tight latency targets, Flink sustains the highest throughput.

  — [IEEE/Unpaywall record](https://unpaywall.org/10.1109%2FTPDS.2020.2978480)
- An earlier paper by the same group (van Dongen, Steurtewagen & Van den Poel, IEEE BigData Congress 2018) proposed fine-grained per-operation latency measurement and found **joins** were the most time-consuming operation in their pipeline. — [paper PDF](https://klarrio.com/wp-content/uploads/IEEE_BigData_Congress_2018_paper_61.pdf)
- ShuffleBench (Henning, Vogel, Leichtfried, Ertl, Rabiser, ICPE '24, DOI 10.1145/3629526.3645036, arXiv:2403.04570) benchmarks shuffle-heavy, state-local aggregation workloads on Flink, Hazelcast, Kafka Streams and Spark. Results: Flink had the highest throughput and Hazelcast the lowest latency. It is open source (Apache-2.0) on Kubernetes tooling. — [arXiv](https://arxiv.org/abs/2403.04570); [Dynatrace Research](https://www.dynatrace.com/research/publications/shufflebench-a-benchmark-for-large-scale-data-shuffling-operations-with-distributed-stream-processing-frameworks/)

### Inferences
Laptop-scale procedure for Spark Structured Streaming vs. Flink:
- **Driver:** a Python/Java producer replays OULAD studentVle rows into Kafka at a controlled constant rate (events/s). It stamps `gen_ts` (generation time) in each record and keeps OULAD's logical `date` as the business event time. Run the producer as a separate process, ideally pinned to separate CPU cores via `taskset`/docker cpusets, to approximate driver/SUT separation on one machine.
- **Latency:**
  - Event-time latency = `sink_write_ts − gen_ts`.
  - Processing-time latency = `sink_write_ts − kafka_append_ts`, using the Kafka record timestamp (LogAppendTime) as an ingestion proxy.
  - Write both timestamps with each output row in Cassandra, or log them, and compute distributions offline.
- **Sustainable throughput:** step the rate down from high (e.g. 200k → 100k → 50k … ev/s). At each step check whether consumer lag (kafka-consumer-groups lag, or Spark progress input vs. processed rows/s) and event-time latency grow continuously. The highest non-growing rate is the sustainable throughput.
- **Reporting:**
  - Discard a warm-up (Karimov used 25% of input). Run ≥3–5 repetitions per configuration.
  - Report p50/p95/p99 and max with variance across runs.
  - Plot latency vs. offered load, plus a latency-over-time line to show backpressure.
- **Knobs that must be stated:**
  - Spark: trigger interval, `maxOffsetsPerTrigger`, shuffle partitions, watermark, state store (default vs. RocksDB).
  - Flink: parallelism, checkpoint interval, watermark strategy, buffer timeout.
  - Note that micro-batch trigger intervals put a floor on Spark's latency. This is consistent with the van Dongen and Yahoo findings.
- **Single-node baseline:** a "streaming" baseline for DuckDB/Postgres is periodic micro-batch `INSERT ... SELECT` refreshes. Measure freshness (age of the newest data visible to the dashboard) rather than per-event latency.

### Gaps
- I did not read the full van Dongen 2020 text, so quantitative results and exact workload definitions are not available here.
- Resource-use measurement methodology (CPU/memory per framework) is not covered by the sources fetched. Docker stats or psutil sampling is a reasonable inference only.
- The Theodolite scalability benchmarking method (Henning & Hasselbring) was not fetched. It is a possible additional citation for scalability metrics.

---

## 5. Batch performance evaluation: data scale, speedup, TPC-style method, synthetic scale-up, dashboard query latency

### Takeaway
The strongest citable guidance for a fair batch comparison (Spark vs. DuckDB/Postgres) is Raasveldt et al. (DBTest 2018), which lists seven pitfalls:
1. non-reproducibility
2. failure to optimise
3. apples vs. oranges
4. incorrect results
5. cold vs. hot/warm runs
6. data preprocessing
7. overly specific tuning

Scaling experiments (runtime vs. data size; speedup vs. cores) follow from these plus TPC-style fixed query sets at multiple scale factors.

### Cited Findings
- Raasveldt, Holanda, Gubner & Mühleisen, "Fair Benchmarking Considered Difficult: Common Pitfalls in Database Performance Testing," DBTest 2018 (SIGMOD workshop). Benchmark results can be influenced, accidentally or deliberately, to favour one system. — [CWI repository](https://ir.cwi.nl/pub/27862); [paper PDF](https://pdet.github.io/assets/papers/benchmarking.pdf); [DBTest slides](https://dbtest.dima.tu-berlin.de/media/DBTEST.io_Presentations/dbtest_raasveldt_18-06.pdf)
- The slides' seven pitfalls are listed in the Takeaway above. A motivating example: a top-conference TPC-H Q1 implementation with hardcoded group counts and undersized types was faster but **incorrect**. — [DBTest slides](https://dbtest.dima.tu-berlin.de/media/DBTEST.io_Presentations/dbtest_raasveldt_18-06.pdf)
- A 2023 systematic literature review of DBMS performance comparisons describes Raasveldt et al. as offering a **checklist** for fair benchmarking (cited there as 24 points; I did not verify the count) and notes that a comparison that cannot be replicated "may present whatever results." — [arXiv:2301.01095](https://arxiv.org/pdf/2301.01095)
- van Dongen & Van den Poel, and Karimov et al., both stress measuring correctness and performance together and stating all tuning. See Section 4. — [Karimov et al. 2018](https://arxiv.org/pdf/1802.08496)

### Inferences
Laptop-feasible batch evaluation design:
- **Workload:** a fixed set of N (e.g. 6–10) analytical queries/jobs, one or more per business requirement. Examples: weekly engagement per module, assessment score distributions, at-risk feature build, dropout funnel by IMD band. These are TPC-style: fixed query text, fixed data generator, multiple scale factors.
- **Scale factors by replication (SF1, SF2, SF4, SF8, …):**
  - Duplicate OULAD with the student key offset (e.g. `id_student + k·10^7`) and the presentation code suffixed, so that PK uniqueness and referential integrity still hold after scaling.
  - Re-run the Section 2 checks on the scaled data to show the generator is correct.
  - Note that replication preserves distributions but not cardinality growth patterns. State this limitation.
- **Metrics:**
  - End-to-end job runtime (wall-clock).
  - Runtime vs. SF (data scaling; ideal is linear).
  - **Speedup** S(p) = T(1 core)/T(p cores) by setting Spark `local[p]` (p = 1, 2, 4, 8) and DuckDB `threads=p`.
  - Parallel efficiency = S(p)/p.
  - Peak memory.
  - Locate the crossover point where Spark overtakes the single-node baseline, if it does on a laptop.
- **Procedure (Raasveldt pitfalls):**
  - Same hardware; report CPU, RAM, disk, OS, versions and configs.
  - Separate cold runs (fresh process, OS cache dropped where possible) from hot runs.
  - ≥5 repetitions; report median and IQR or min/max.
  - Include or exclude load/preprocessing time explicitly and consistently.
  - Verify query results match across systems before timing (reuse the reconciliation checksums).
  - Publish scripts for reproducibility.
- **Dashboard query latency (serving layer):**
  - Issue the application's actual queries (Cassandra partition-key lookups; warehouse aggregates) from a client.
  - Report p50/p95/p99 over ≥100–1000 requests after warm-up, optionally at 1/10/50 concurrent clients.
  - Compare against an interactive-response target. The threshold must be justified from HCI literature, which is not fetched here (see Gaps).
- Spark on a single laptop is expected to carry fixed overhead (JVM startup, task scheduling) that a single-node engine avoids at small scale. The report should present this honestly as a trade-off (horizontal scalability vs. small-data efficiency), not as a failure.

### Gaps
- I did not fetch the TPC-H/TPC-DS specifications (tpc.org), so official TPC metric definitions (e.g. QphH, power/throughput tests) are not cited here.
- I did not fetch canonical sources for the speedup/scale-up definitions (e.g. Amdahl, Gustafson, DeWitt & Gray 1992 "Parallel database systems"). The formulas above are standard but uncited.
- I did not fetch a citable source for interactive latency thresholds for dashboards (e.g. Nielsen's 0.1 s / 1 s / 10 s limits; Liu & Heer 2014 on latency in visual analytics).
- I could not verify Raasveldt's full checklist text.

---

## 6. Evaluating the effectiveness of the data-driven / learning-analytics application

### Takeaway
Use a layered evaluation:
1. **Task-based** demonstration per business requirement: can the user answer the requirement's question correctly and quickly?
2. **Usability** with SUS, interpreted with Bangor et al.'s adjective scale.
3. **LA-specific perceived value** with EFLA (Scheffel et al.).
4. **Predictive quality** of the at-risk model, with metrics suited to class imbalance and to the earliness trade-off (Ouroboros).

Learning-dashboard reviews (Schwendimann et al. 2017) note that most dashboard evaluations are exploratory, which justifies a modest but systematic student-team study.

### Cited Findings
- Schwendimann et al., "Perceiving Learning at a Glance: A Systematic Literature Review of Learning Dashboard Research," *IEEE TLT* 10(1):30–41, 2017, DOI 10.1109/TLT.2016.2599522.
  - Corpus: 346 papers screened, 55 analysed.
  - Studies are classified by type and by evaluation maturity.
  - Most are exploratory or proof-of-concept.
  - The authors call for longitudinal studies in authentic settings and systematic comparisons of dashboard designs.

  — [EPFL Infoscience](https://infoscience.epfl.ch/record/220672?ln=en); [UVa repository](https://uvadoc.uva.es/handle/10324/74413)
- Scheffel, Drachsler, Toisoul, Ternier & Specht, "The Proof of the Pudding: Examining Validity and Reliability of the Evaluation Framework for Learning Analytics," EC-TEL 2017, LNCS pp. 194–208, DOI 10.1007/978-3-319-66610-5_15.
  - The authors built LA widgets for a MOOC dashboard and scored them with EFLA.
  - Principal component and reliability analysis show that EFLA distinguished between widget versions and was highly reliable after slight adjustment of its dimensions.
  - Example items ask whether the tool stimulates studying/teaching more efficiently or effectively.

  — [Springer](https://link.springer.com/chapter/10.1007/978-3-319-66610-5_15); [OU repository](https://research.ou.nl/en/publications/the-proof-of-the-pudding-examining-validity-and-reliability-of-th/); [CORE full text](https://core.ac.uk/download/199946094.pdf)
- Scheffel's doctoral thesis, *The Evaluation Framework for Learning Analytics*, documents EFLA's development and validation. — [OU repository](https://research.ou.nl/en/publications/the-evaluation-framework-for-learning-analytics/)
- Bangor, Kortum & Miller, "Determining What Individual SUS Scores Mean: Adding an Adjective Rating Scale," *J. Usability Studies* 4(3):114–123, 2009. A 7-point adjective rating was added to nearly 1,000 SUS surveys. It correlated with SUS at r = 0.822 and helps interpret individual SUS scores for non-specialists. — [JUS landing page](https://uxpajournal.org/?p=1440); [PDF](https://uxpajournal.org/wp-content/uploads/sites/7/pdf/JUS_Bangor_May2009.pdf)
- Ouroboros (LAK '17) targets early identification of at-risk students on OULAD-origin OU data, explicitly treating class imbalance in training and test sets. Per the UK REF record (a secondary source), the work ran in production at the OU for 3 years in 25 modules affecting 13,252 students. — [CORE](https://core.ac.uk/download/83955564.pdf); [REF 2021 record](https://results2021.ref.ac.uk/outputs/a9aa8e18-523c-4d00-8f90-b179a088406b?page=1)
- OULAD contains demographics, assessment results and VLE interaction logs for 32,593 students in 22 module-presentations, which supports student-, tutor- and course-level use cases. — [Kuzilek et al. 2017](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676)

### Inferences
Proposed evaluation protocol:
- **Requirement-to-evidence matrix:** for each of the 2·n business requirements, list the user group, the task, the data product (table/view/stream), the application screen, the acceptance criterion, and the measured result. This matches the grading item "each demonstrated business requirement + data exploitation result".
- **Task-based test:** 5–8 participants per user group (students/classmates role-playing tutors, course managers, learners), 1–2 tasks per requirement (e.g. "Which students in module AAA-2014J have had no VLE activity in the last 14 days?").
  - **Task success rate**: the answer matches the ground truth computed by a reference SQL query.
  - **Time-on-task.**
  - **Error count.**
- **Usability:** the SUS questionnaire after the tasks. Report the mean, SD and the Bangor adjective band.
- **Perceived LA value:** a short EFLA-based questionnaire (data, awareness/reflection, impact dimensions) on a Likert scale. Report Cronbach's α if n allows, otherwise descriptive only, and state the small-sample limitation.
- **At-risk prediction model:**
  - Positive class = Fail or Withdrawn (minority vs. Pass/Distinction, depending on module).
  - Report ROC-AUC, **PR-AUC**, and precision/recall/F1 on the at-risk class, plus a confusion matrix at the chosen threshold.
  - Report **recall@top-k** (e.g. top 10% flagged), which matches tutor capacity.
  - Plot metrics vs. **prediction day *t*** (e.g. day 0, 14, 28, 56, 90) to show the earliness/accuracy trade-off.
  - Evaluate on a later presentation (temporal hold-out; see Section 3).
  - Compare against a trivial baseline (e.g. "no VLE activity in first 2 weeks" or "missed first assignment") so the DE-built features show their value.
- **Data-freshness effectiveness:** measure the time from an event entering Kafka to the at-risk flag or engagement metric appearing on the dashboard. This links the Section 4 latency to user value.

### Gaps
- I did not fetch Brooke (1996) "SUS: a quick and dirty usability scale" (the original SUS source). Cite it from the book chapter after verifying.
- I did not retrieve Bangor's exact SUS adjective cut-offs. Read them from the PDF before using them.
- I did not obtain the EFLA item list, the final dimensions, or the reliability values (the CORE PDF holds them).
- I fetched no peer-reviewed source for PR-AUC on imbalanced data (e.g. Saito & Rehmsmeier 2015, PLoS ONE) or for earliness-accuracy metrics in early-warning systems. These should be verified before citing.
- I did not fetch Jivet et al. (LAK 2018, "License to evaluate") or Verbert et al. on dashboard evaluation. They are optional extra citations.
