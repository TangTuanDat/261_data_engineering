# CLAUDE.md

## Project
Course project: Data Engineering (CO5173), HCMUT, Semester 1 2026–2027 (HK261), education domain.
- `report/`: LaTeX report (Vietnamese).
- `dataset/`: project data.
- repo root: application (frontend + backend).

## Project requirements (from course spec; project only, not the in-class Presentation)
Topic: build a system proving a data engineering solution succeeds in the education domain. Three parts: (i) business + data in the domain, (ii) data engineering for the business requirements, (iii) an application bringing results to users. Focus: data management and processing.
- Technologies: at least one data management tech (e.g. Redshift, Hive, Synapse, Cassandra, BigQuery/BigLake, Couchbase, Databricks, Neo4j, RavenDB, DynamoDB, Oracle lakehouse) and one data processing tech (e.g. Flink, Spark Streaming, Hadoop MapReduce, Storm, Kafka Streams).
- At least 2·n business requirements (n = members), tied to business objectives; give rationale for how data engineering supports each.
- Report must cover:
  1. Context of the project topic.
  2. Stakeholders (especially users), business requirements, data usage needs.
  3. Expected data sources and data characteristics relevant to data engineering.
  4. The data engineering solution + at least one alternative solution for comparison/benchmarking (Big Data perspectives).
  5. Data management and data processing technologies and how they are leveraged.
  6. The application.
  7. Evaluation: data correctness after DE, performance of the DE solution, effectiveness of data exploitation via the application.
  8. Conclusions.
- Deliverables (due end of course, files named with group ID): final report PDF; slides PDF (DE solution + application demo); video mp4/webm 20–30 min; runnable application demo.
- Grading highlights: report with 4–7 well-structured sections; technology content with >3 illustrative examples; <10% required content missing; systematic evaluation with clearly defined criteria; UI fitting user characteristics; each demonstrated business requirement + data exploitation result scores 4/n per 10.
- Bonus: more alternative solutions with strong evaluation, more user groups and interesting requirements, research-backed discussion.

## Hard rules
- Never access anything outside this workspace (`261-data-engineering/`) without asking the user first: no reading, listing, searching, writing, or deleting there. This applies to all tools, including Bash. Docker commands for this project's own containers, images, and volumes count as inside the workspace.
- NEVER read, list, search, or reference `report/archived/` unless the user explicitly asks in the current session. Applies to all tools, including Bash.
- Report prose in Vietnamese. Do not change preamble, class, or layout unless asked.
- Before editing report files, follow `.claude/rules/latex-report.md`.
- Diagrams (architecture, pipeline, data flow, ER, sequence): Excalidraw only. No TikZ, Mermaid, draw.io, or plotting libraries for diagrams. Ask before choosing a tool for data charts.
- Never launch a PDF viewer. The user runs zathura on `report/build/main.pdf`.
- No identifying information of previous authors anywhere.
- Never delete recursively without the user's approval in the current session (`rm -r`, `rm -rf`, `find -delete`, `git clean`, scripted equivalents). Deleting single named files is fine.
- Never commit, push, or change git history without approval (`commit`, `push`, `reset`, `rebase`, `amend`, `filter-branch`, force anything). When uncommitted changes exceed ~300 lines (`git diff --stat`), suggest a commit; do not make it.
- `main` is protected by the GitHub ruleset "No changing history" (PR with 1 approval, no deletion, no force-push; only the repo owner bypasses). Claude acts with the owner's credentials, so it would bypass too: never push to `main` directly. Work on a branch and open a PR unless the user explicitly says to push to `main`.
- No AI attribution anywhere: no `Co-Authored-By` trailers, "Generated with" lines, or similar in commit messages, PR descriptions, or files.

## Report build
- Config: `report/.latexmkrc` (pdflatex). Output and aux: `report/build/` (latexmk creates `build/Sections/` for `\include`).
- Build once per task, after all edits: `cd report && latexmk`. Never build per edit. Never clean unless the build is corrupted.
- If `pgrep -f '[l]atexmk.*-pvc'` finds the user's watcher, do not build; wait a few seconds, then read the log. (Bracket keeps pgrep from matching its own shell.)
- Errors: `grep -nE ':[0-9]+: |^!' report/build/main.log` must be empty before finishing.
- Title page filled 2026-11-11 (title "Hệ thống cảnh báo sớm và phân tích học tập cho đào tạo từ xa", 3 members, date 15/11/2026); no placeholders left. Results in `result.tex`/`future.tex` are filled from measured runs (`_bench/` in the lakehouse volume); keep them that way. No user test (SUS/EFLA) was run; it was removed from the method on 2026-11-11.

## Diagrams
- Source: `report/diagrams/<name>.excalidraw` (valid Excalidraw JSON; keep editable, never delete).
- Export (run from `report/`): `excalidraw render diagrams/<name>.excalidraw --scale 2 --out figures/<name>.png` → `report/figures/<name>.png` → `\includegraphics{figures/<name>.png}`. Local render, no login needed.
- Re-export only diagrams changed in the current task, before the build.

## Dataset
- `dataset/`: inspect structure with listings, headers, and samples (`head`, schema, row counts). Do not load large files whole into context.

## Data engineering stack (decided 2026-11-08)
- Ingestion: Kafka (replays `studentVle` by simulated day). Processing: Spark 3.5.x batch + Structured Streaming (pinned to 3.5 for the Cassandra connector).
- Storage: Delta Lake 3.3.x medallion layers (Bronze/Silver/Gold) on local Spark, Hive Metastore as table catalog (pin a version Spark 3.5's Hive client supports; unverified), SQL via Spark Thrift Server; Cassandra for low-latency serving (BR1 alerts, per-student lookups).
- Alternatives benchmarked in the report: single-node DuckDB (batch), Flink (streaming).
- Research: `reports/OULAD data engineering research.md`, notes in `research_notes/`. Dataset numbers: `python3 -I scripts/profile_oulad.py dataset`.

## Application (decided 2026-11-09)
- Frontend `src/frontend/`: React 19 + Vite 7 + TypeScript; Docker image is nginx serving `dist/` and proxying `/api` to `api:8000`.
- Backend `src/backend/`: Python package `oulad/` (`batch/` medallion jobs, `streaming/` Kafka replay + Structured Streaming, `api/` FastAPI). One directory per tool, each with its Dockerfile and config: `spark/`, `kafka/`, `cassandra/`, `hive-metastore/`, `postgres/` (metastore DB), `api/`.
- Root `docker-compose.yml` builds everything. Versions: Spark 3.5.9, Delta 3.3.3, Spark Cassandra Connector 3.5.1, Kafka 3.9.2 (KRaft), Cassandra 5.0.9, Hive Metastore 3.1.3 on Postgres 16 (verified with Spark's built-in Hive 2.3.9 client).
- User chose stability over newest versions (2026-11-09); do not upgrade unless asked. Tested and rejected: Spark 4.1.4 (no Cassandra connector build for Spark 4; 3.5.1's SQL extension fails every query with NoSuchMethodError) and Hive Metastore 4.x (removed the `get_table` Thrift call that Spark's built-in Hive client needs).
- Run: `docker compose up -d --build`; jobs: `docker compose run --rm spark-batch [python3 -m oulad.batch.<job>]`; streaming: `docker compose --profile streaming up -d`.
- Fedora host with SELinux: bind mounts and the shared `lakehouse` volume need `:z`. The metastore uses umask 000 so Spark (uid 185) can write into directories it creates (uid 1000).
