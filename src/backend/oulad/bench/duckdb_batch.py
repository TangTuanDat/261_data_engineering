"""Phương án B: the batch branch (Bronze, Silver, Gold) on single-node DuckDB.

Same cleaning rules and star schema as oulad.batch.*, rewritten in SQL (report
architect.tex). Tables live in one DuckDB database file, one schema per layer.
Comments name the Spark function each statement mirrors; check C10 compares the
Gold tables of both engines row by row (oulad.bench.compare).

Run: python3 -m oulad.bench.duckdb_batch --raw DIR --db FILE [--threads N]
"""

import argparse
import time

import duckdb

from oulad import schemas
from oulad.schemas import SILVER_TABLES, SOURCES, TYPES

DUCK_TYPES = {"int": "INTEGER", "double": "DOUBLE"}
ENROLMENT = "id_student, code_module, code_presentation"
FIRST_DAY, LAST_DAY = -25, 269
PASSED = "('Pass', 'Distinction')"


def _q(values: tuple[str, ...]) -> str:
    return "(" + ", ".join(f"'{v}'" for v in values) + ")"


def bronze(con: duckdb.DuckDBPyConnection, raw: str) -> dict[str, int]:
    """oulad.batch.bronze: every column as text, plus the two lineage columns."""
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    counts = {}
    for name, columns in SOURCES.items():
        path = f"{raw}/{name}.csv"
        header = con.execute(f"SELECT * FROM read_csv('{path}', header = true, all_varchar = true) LIMIT 0").description
        if tuple(c[0] for c in header) != columns:  # Spark: enforceSchema = false
            raise ValueError(f"{path}: header {header} does not match {columns}")
        con.execute(
            f"CREATE OR REPLACE TABLE bronze.{name.lower()} AS "
            f"SELECT *, '{path}' AS _source_file, current_timestamp AS _ingested_at "
            f"FROM read_csv('{path}', header = true, all_varchar = true)"
        )
        counts[f"bronze.{name.lower()}"] = con.execute(f"SELECT count(*) FROM bronze.{name.lower()}").fetchone()[0]
    return counts


def _typed(source: str) -> tuple[str, str]:
    """cleaning.cast_typed: (typed rows query, rejected rows query) over the Bronze table."""
    columns, types = SOURCES[source], TYPES[source]
    nulled = ", ".join(f"CASE WHEN trim({c}) IN ('{schemas.MISSING_TOKEN}', '') THEN NULL ELSE trim({c}) END AS {c}" for c in columns)
    cast = ", ".join(f"TRY_CAST({c} AS {DUCK_TYPES[types[c]]}) AS {c}" if c in types else c for c in columns)
    raw = ", ".join(f"{c} AS _raw_{c}" for c in types)
    failed = " OR ".join(f"(_raw_{c} IS NOT NULL AND {c} IS NULL)" for c in types) or "false"
    failed_list = ", ".join(f"CASE WHEN _raw_{c} IS NOT NULL AND {c} IS NULL THEN '{c}' END" for c in types)
    base = f"(SELECT {cast}, {raw or 'NULL AS _none'} FROM (SELECT {nulled} FROM bronze.{source.lower()}))"
    good = f"SELECT {', '.join(columns)} FROM {base} WHERE NOT ({failed})"
    raw_json = ", ".join(f"'{c}', {f'_raw_{c}' if c in types else c}" for c in columns)
    bad = (
        f"SELECT '{source}' AS source, json_object({raw_json})::VARCHAR AS raw_row, "
        f"array_to_string(list_filter([{failed_list}], x -> x IS NOT NULL), ',') AS failed_columns "
        f"FROM {base} WHERE {failed}"
    )
    return good, bad


def silver(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """oulad.batch.silver with the oulad.cleaning rules."""
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")
    typed, rejects = {}, []
    for source in SOURCES:
        good, bad = _typed(source)
        con.execute(f"CREATE OR REPLACE TEMP TABLE typed_{source.lower()} AS {good}")
        typed[source] = f"typed_{source.lower()}"
        rejects.append(bad)

    imd = "CASE WHEN imd_band = '10-20' THEN '10-20%' ELSE imd_band END"
    info_cols = ", ".join(f"{imd} AS imd_band" if c == "imd_band" else c for c in SOURCES["studentInfo"])
    queries = {
        "courses": f"SELECT * FROM {typed['courses']}",
        # impute_deadlines + with_week
        "assessments": f"""
            SELECT a.code_module, a.code_presentation, a.id_assessment, a.assessment_type,
                   coalesce(a.date, c.module_presentation_length) AS date, a.weight,
                   a.date IS NULL AS deadline_imputed,
                   CAST(floor(coalesce(a.date, c.module_presentation_length) / 7) AS INTEGER) AS week
            FROM {typed['assessments']} a
            LEFT JOIN {typed['courses']} c USING (code_module, code_presentation)""",
        "vle": f"SELECT * FROM {typed['vle']}",
        "studentInfo": f"SELECT {info_cols} FROM {typed['studentInfo']}",  # normalize_imd_band
        "studentRegistration": f"SELECT *, date_unregistration IS NOT NULL AS is_unregistered FROM {typed['studentRegistration']}",
        "studentAssessment": f"""
            SELECT id_assessment, id_student, date_submitted, is_banked = 1 AS is_banked, score,
                   CAST(floor(date_submitted / 7) AS INTEGER) AS week_submitted
            FROM {typed['studentAssessment']}""",
        # dedupe_daily_clicks + flag_after_unregistration + with_week
        "studentVle": f"""
            SELECT v.*, coalesce(v.date > r.date_unregistration, false) AS after_unregistration,
                   CAST(floor(v.date / 7) AS INTEGER) AS week
            FROM (
                SELECT id_student, code_module, code_presentation, id_site, date,
                       CAST(sum(sum_click) AS INTEGER) AS sum_click, CAST(count(*) AS INTEGER) AS n_source_rows
                FROM {typed['studentVle']}
                GROUP BY id_student, code_module, code_presentation, id_site, date
            ) v
            LEFT JOIN {typed['studentRegistration']} r USING ({ENROLMENT})""",
    }
    counts = {}
    for source, query in queries.items():
        table, keys = SILVER_TABLES[source]
        con.execute(f"CREATE OR REPLACE TABLE silver.{table} AS {query}")
        # merge_table fails on a duplicate key in the input (check C3); do the same.
        dupes = con.execute(f"SELECT count(*) FROM (SELECT 1 FROM silver.{table} GROUP BY {', '.join(keys)} HAVING count(*) > 1)").fetchone()[0]
        if dupes:
            raise ValueError(f"silver.{table}: {dupes} duplicate keys")
        counts[f"silver.{table}"] = con.execute(f"SELECT count(*) FROM silver.{table}").fetchone()[0]
    con.execute("CREATE OR REPLACE TABLE silver.rejects AS " + " UNION ALL ".join(rejects))
    counts["silver.rejects"] = con.execute("SELECT count(*) FROM silver.rejects").fetchone()[0]
    return counts


def _status() -> str:
    """rules.submission_status."""
    return f"""CASE
        WHEN s.submitted AND coalesce(s.is_banked, false) THEN '{schemas.STATUS_BANKED}'
        WHEN s.submitted AND s.date_submitted <= a.deadline THEN '{schemas.STATUS_ON_TIME}'
        WHEN s.submitted THEN '{schemas.STATUS_LATE}'
        WHEN r.date_unregistration IS NOT NULL AND r.date_unregistration <= a.deadline THEN '{schemas.STATUS_UNREGISTERED}'
        ELSE '{schemas.STATUS_MISSING}' END"""


def _registered_on(day: str) -> str:
    """cleaning.registered_on."""
    return (
        f"((date_registration IS NULL OR date_registration <= {day}) "
        f"AND (date_unregistration IS NULL OR date_unregistration > {day}))"
    )


def _quantiles(col: str) -> str:
    """gold._quantiles: exact percentiles with linear interpolation, like Spark's percentile."""
    return ", ".join(f"quantile_cont({col}, {q}) AS {col}_p{p}" for q, p in ((0.25, 25), (0.5, 50), (0.75, 75)))


def _cohort_stats(source: str, keys: str) -> str:
    return (
        f"SELECT {keys}, count(*) AS n_students, {_quantiles('clicks_week')}, {_quantiles('clicks_cum')}, "
        f"{_quantiles('avg_score_cum')} FROM {source} GROUP BY {keys}"
    )


def _usage_stats() -> str:
    return """CAST(sum(sum_click) AS BIGINT) AS total_clicks,
        count(DISTINCT id_student) AS n_students,
        count(DISTINCT CASE WHEN passed THEN id_student END) AS n_students_passed,
        count(DISTINCT CASE WHEN NOT passed THEN id_student END) AS n_students_not_passed"""


def _with_rates(source: str) -> str:
    return f"""SELECT x.*, g.n_enrolled, g.n_enrolled_passed, g.n_enrolled_not_passed,
        x.n_students / nullif(g.n_enrolled, 0) AS usage_rate,
        x.n_students_passed / nullif(g.n_enrolled_passed, 0) AS usage_rate_passed,
        x.n_students_not_passed / nullif(g.n_enrolled_not_passed, 0) AS usage_rate_not_passed,
        x.n_students_passed / nullif(g.n_enrolled_passed, 0) - x.n_students_not_passed / nullif(g.n_enrolled_not_passed, 0) AS usage_rate_gap
        FROM ({source}) x JOIN group_sizes g USING (code_module, code_presentation)"""


def gold(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """oulad.batch.gold: dimensions, facts, marts, and the BR5 feature snapshot."""
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    tables = {
        # build_dimensions
        "dim_module_presentation": """
            SELECT code_module, code_presentation,
                   CAST(substring(code_presentation, 1, 4) AS INTEGER) AS year,
                   substring(code_presentation, 5, 1) AS presentation_type,
                   CASE WHEN substring(code_presentation, 5, 1) = 'B' THEN 'February' ELSE 'October' END AS start_month,
                   module_presentation_length AS length_days,
                   CASE WHEN code_module IN ('AAA', 'BBB', 'GGG') THEN 'Social Sciences' ELSE 'STEM' END AS domain
            FROM silver.courses""",
        "dim_student": f"""
            SELECT {ENROLMENT}, gender, region, highest_education, imd_band, age_band, disability,
                   num_of_prev_attempts, studied_credits
            FROM silver.student_info""",
        "dim_material": "SELECT *, week_from IS NOT NULL AS has_planned_week FROM silver.vle",
        "dim_assessment": """
            SELECT * EXCLUDE (date, week), date AS deadline, week AS deadline_week,
                   row_number() OVER (PARTITION BY code_module, code_presentation, assessment_type
                                      ORDER BY date, id_assessment) AS seq_in_type
            FROM silver.assessments""",
        "dim_day": f"""
            SELECT CAST(range AS INTEGER) AS day, CAST(floor(range / 7) AS INTEGER) AS week, range < 0 AS is_before_start
            FROM range({FIRST_DAY}, {LAST_DAY + 1})""",
        # build_facts
        "fact_student_daily_activity": "SELECT * FROM silver.student_vle",
        "fact_assessment_submission": f"""
            SELECT a.id_assessment, r.id_student, r.code_module, r.code_presentation, a.assessment_type, a.deadline,
                   s.date_submitted, s.is_banked, s.score, {_status()} AS status
            FROM silver.student_registration r
            JOIN gold.dim_assessment a USING (code_module, code_presentation)
            LEFT JOIN (SELECT *, true AS submitted FROM silver.student_assessment) s
                   ON s.id_student = r.id_student AND s.id_assessment = a.id_assessment""",
        "fact_enrollment_outcome": f"""
            SELECT {ENROLMENT}, i.final_result, r.date_registration, r.date_unregistration, r.is_unregistered,
                   i.studied_credits, i.num_of_prev_attempts,
                   CAST(coalesce(e.total_clicks, 0) AS BIGINT) AS total_clicks,
                   CAST(coalesce(e.active_days, 0) AS INTEGER) AS active_days
            FROM silver.student_registration r
            JOIN silver.student_info i USING ({ENROLMENT})
            LEFT JOIN (
                SELECT {ENROLMENT}, sum(sum_click) AS total_clicks, count(DISTINCT date) AS active_days
                FROM silver.student_vle WHERE NOT after_unregistration GROUP BY {ENROLMENT}
            ) e USING ({ENROLMENT})""",
        # build_student_weekly
        "mart_student_weekly": f"""
            WITH grid AS (
                SELECT o.id_student, o.code_module, o.code_presentation, o.final_result,
                       o.date_registration, o.date_unregistration, w.week
                FROM gold.fact_enrollment_outcome o
                JOIN (SELECT code_module, code_presentation,
                             unnest(range({FIRST_DAY // 7}, CAST(floor((length_days - 1) / 7) AS INTEGER) + 1)) AS week
                      FROM gold.dim_module_presentation) w USING (code_module, code_presentation)
            ), clicks AS (
                SELECT {ENROLMENT}, week, sum(sum_click) AS clicks_week, count(DISTINCT date) AS active_days_week,
                       max(date) AS last_click_day
                FROM gold.fact_student_daily_activity WHERE NOT after_unregistration
                GROUP BY {ENROLMENT}, week
            ), subs AS (
                SELECT {ENROLMENT}, CAST(floor(date_submitted / 7) AS INTEGER) AS week,
                       count(*) AS n_submitted_week, count(score) AS n_scored_week, sum(score) AS score_sum_week,
                       sum(CASE WHEN status = 'late' THEN 1 ELSE 0 END) AS n_late_week,
                       max(date_submitted) AS last_submission_day
                FROM gold.fact_assessment_submission WHERE status IN ('on_time', 'late')
                GROUP BY ALL
            ), filled AS (
                SELECT g.*, coalesce(c.clicks_week, 0) AS clicks_week, coalesce(c.active_days_week, 0) AS active_days_week,
                       c.last_click_day, coalesce(s.n_submitted_week, 0) AS n_submitted_week,
                       coalesce(s.n_scored_week, 0) AS n_scored_week, coalesce(s.score_sum_week, 0) AS score_sum_week,
                       coalesce(s.n_late_week, 0) AS n_late_week, s.last_submission_day
                FROM grid g
                LEFT JOIN clicks c USING ({ENROLMENT}, week)
                LEFT JOIN subs s USING ({ENROLMENT}, week)
            ), running AS (
                SELECT *, week * 7 + 6 AS week_end_day,
                    sum(clicks_week) OVER w AS clicks_cum,
                    sum(active_days_week) OVER w AS active_days_cum,
                    sum(n_submitted_week) OVER w AS n_submitted_cum,
                    sum(n_late_week) OVER w AS n_late_cum,
                    sum(score_sum_week) OVER w / nullif(sum(n_scored_week) OVER w, 0) AS avg_score_cum,
                    max(last_click_day) OVER w AS max_click_day,
                    max(last_submission_day) OVER w AS max_submission_day
                FROM filled
                WINDOW w AS (PARTITION BY {ENROLMENT} ORDER BY week ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
            )
            SELECT {ENROLMENT}, week, week_end_day, final_result,
                   {_registered_on('week_end_day')} AS is_registered,
                   CAST(clicks_week AS BIGINT) AS clicks_week, CAST(clicks_cum AS BIGINT) AS clicks_cum,
                   CAST(active_days_week AS INTEGER) AS active_days_week, CAST(active_days_cum AS INTEGER) AS active_days_cum,
                   CAST(n_submitted_cum AS INTEGER) AS n_submitted_cum, CAST(n_late_cum AS INTEGER) AS n_late_cum,
                   avg_score_cum,
                   greatest(coalesce(max_click_day, max_submission_day), coalesce(max_submission_day, max_click_day)) AS last_event_day
            FROM running""",
        # build_marts
        "mart_cohort_weekly": _cohort_stats("gold.mart_student_weekly WHERE is_registered", "code_module, code_presentation, week"),
        "mart_success_benchmark": f"""
            WITH mp AS (SELECT code_module, code_presentation, year, presentation_type FROM gold.dim_module_presentation),
            paired AS (
                SELECT s.*, t.code_presentation AS target_presentation
                FROM gold.mart_student_weekly s
                JOIN mp USING (code_module, code_presentation)
                JOIN mp t ON t.code_module = s.code_module AND t.presentation_type = mp.presentation_type AND mp.year < t.year
                WHERE s.is_registered AND s.final_result IN {PASSED}
            )
            SELECT st.* EXCLUDE (target_presentation), st.target_presentation AS code_presentation, src.source_presentations
            FROM ({_cohort_stats('paired', 'code_module, target_presentation, week')}) st
            JOIN (SELECT code_module, target_presentation,
                         string_agg(DISTINCT code_presentation, ',' ORDER BY code_presentation) AS source_presentations
                  FROM paired GROUP BY ALL) src USING (code_module, target_presentation)""",
    }
    counts = {}
    for name, query in tables.items():
        con.execute(f"CREATE OR REPLACE TABLE gold.{name} AS {query}")
        counts[f"gold.{name}"] = con.execute(f"SELECT count(*) FROM gold.{name}").fetchone()[0]

    # BR4 marts: usage rates per final-result group, over every enrolment of the presentation.
    con.execute(f"""CREATE OR REPLACE TEMP TABLE outcome AS
        SELECT {ENROLMENT}, final_result IN {PASSED} AS passed FROM gold.fact_enrollment_outcome""")
    con.execute("""CREATE OR REPLACE TEMP TABLE group_sizes AS
        SELECT code_module, code_presentation, count(*) AS n_enrolled,
               sum(CAST(passed AS INTEGER)) AS n_enrolled_passed, sum(CAST(NOT passed AS INTEGER)) AS n_enrolled_not_passed
        FROM outcome GROUP BY ALL""")
    con.execute(f"""CREATE OR REPLACE TEMP TABLE usage AS
        SELECT a.*, o.passed FROM gold.fact_student_daily_activity a JOIN outcome o USING ({ENROLMENT})
        WHERE NOT a.after_unregistration""")
    material = "SELECT id_site, code_module, code_presentation, activity_type, week_from, week_to, has_planned_week FROM gold.dim_material"
    marts = {
        "mart_material_usage": _with_rates(f"""
            SELECT u.*, m.activity_type, m.week_from, m.week_to, m.has_planned_week,
                   CASE WHEN m.has_planned_week THEN u.week BETWEEN m.week_from AND m.week_to END AS in_planned_window
            FROM (SELECT id_site, code_module, code_presentation, week, {_usage_stats()} FROM usage GROUP BY ALL) u
            JOIN ({material}) m USING (id_site, code_module, code_presentation)"""),
        "mart_material_summary": _with_rates(f"""
            SELECT m.*, coalesce(t.total_clicks, 0) AS total_clicks, coalesce(t.n_students, 0) AS n_students,
                   coalesce(t.n_students_passed, 0) AS n_students_passed,
                   coalesce(t.n_students_not_passed, 0) AS n_students_not_passed, t.first_week, t.last_week
            FROM ({material}) m
            LEFT JOIN (SELECT id_site, code_module, code_presentation, {_usage_stats()},
                              min(week) AS first_week, max(week) AS last_week
                       FROM usage GROUP BY ALL) t USING (id_site, code_module, code_presentation)"""),
        # build_feature_snapshot
        "feature_snapshot_weekly": f"""
            SELECT {ENROLMENT}, w.week, w.week_end_day AS snapshot_day, w.clicks_cum, w.active_days_cum,
                   w.clicks_week AS clicks_last_week, w.n_submitted_cum AS n_submitted, w.avg_score_cum AS avg_score,
                   w.n_late_cum AS n_late, d.num_of_prev_attempts, d.studied_credits, d.gender, d.region,
                   d.highest_education, d.imd_band, d.age_band, d.disability, w.last_event_day,
                   CAST(w.final_result IN ('Fail', 'Withdrawn') AS INTEGER) AS label_at_risk
            FROM gold.mart_student_weekly w JOIN gold.dim_student d USING ({ENROLMENT})
            WHERE w.week >= 0 AND w.is_registered""",
    }
    for name, query in marts.items():
        con.execute(f"CREATE OR REPLACE TABLE gold.{name} AS {query}")
        counts[f"gold.{name}"] = con.execute(f"SELECT count(*) FROM gold.{name}").fetchone()[0]
    return counts


def run(raw: str, db: str, threads: int, memory: str) -> dict[str, float]:
    """Run the three layers into a fresh database file; return seconds per step."""
    con = duckdb.connect(db)
    con.execute(f"SET threads = {threads}")
    con.execute(f"SET memory_limit = '{memory}'")
    con.execute("SET preserve_insertion_order = false")
    seconds = {}
    for step, fn in (("bronze", lambda: bronze(con, raw)), ("silver", lambda: silver(con)), ("gold", lambda: gold(con))):
        start = time.perf_counter()
        counts = fn()
        seconds[step] = time.perf_counter() - start
        for table, n in counts.items():
            print(f"{table}: {n} rows")
        print(f"{step}: {seconds[step]:.1f}s", flush=True)
    con.close()
    return seconds


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw", required=True)
    parser.add_argument("--db", required=True)
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--memory", default="2GB")
    args = parser.parse_args()
    run(args.raw, args.db, args.threads, args.memory)


if __name__ == "__main__":
    main()
