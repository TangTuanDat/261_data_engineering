"""HTTP API for the frontend.

Cassandra serves the per-student lookups (BR1, BR2, BR5); Spark SQL over Gold serves
the analytical screens (BR3, BR4, BR6).

Run: uvicorn oulad.api.main:app --host 0.0.0.0 --port 8000
"""

from functools import lru_cache

from fastapi import FastAPI, HTTPException, Query

from oulad.api.db import cassandra_session, spark_sql

app = FastAPI(title="OULAD learning analytics API")

# BR6 breakdowns the management screen may group by (column names, never user text in SQL).
OUTCOME_DIMENSIONS = ("imd_band", "region", "age_band", "disability", "highest_education", "gender")


@app.get("/api/health")
def health() -> dict:
    """Report whether each serving backend answers."""
    status = {}
    try:
        cassandra_session().execute("SELECT release_version FROM system.local")
        status["cassandra"] = "ok"
    except Exception as exc:
        status["cassandra"] = f"error: {exc}"
    try:
        spark_sql("SELECT 1")
        status["spark_thrift"] = "ok"
    except Exception as exc:
        status["spark_thrift"] = f"error: {exc}"
    return status


@app.get("/api/catalog")
def catalog() -> dict[str, list[str]]:
    """Tables registered in the Hive Metastore, per medallion layer."""
    layers = {}
    for layer in ("bronze", "silver", "gold"):
        try:
            layers[layer] = [row["tableName"] for row in spark_sql(f"SHOW TABLES IN {layer}")]
        except Exception:
            layers[layer] = []
    return layers


@lru_cache(maxsize=1)
def _presentations() -> tuple[dict, ...]:
    rows = spark_sql(
        "SELECT code_module, code_presentation, year, domain, length_days "
        "FROM gold.dim_module_presentation ORDER BY code_module, code_presentation"
    )
    return tuple(rows)


@app.get("/api/presentations")
def presentations() -> list[dict]:
    """Module presentations (classes). Risk scores exist for the 2014 ones only."""
    return list(_presentations())


@app.get("/api/clock")
def clock() -> dict:
    """Last simulated day the streaming job closed, or null before the replay starts."""
    row = cassandra_session().execute("SELECT sim_day, updated_at FROM sim_clock WHERE name = 'stream'").one()
    return {"sim_day": row.sim_day if row else None, "updated_at": row.updated_at if row else None}


# --- BR1: inactivity alerts (Cassandra) -------------------------------------


@app.get("/api/alerts")
def alerts(
    module: str,
    presentation: str,
    day: int | None = None,
    student: str = Query("", max_length=12, pattern=r"^\d*$", description="digits of id_student to match"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
) -> dict:
    """One page of a class's alerts on simulated day `day` (default: the latest closed day).

    Most inactive first. `student` keeps the students whose id contains those digits.
    The day's alerts are one clustering slice of the class partition (at most a few
    thousand rows), so the API reads the slice and pages it; the summary covers the day.
    """
    if day is None:
        day = clock()["sim_day"]
    empty = {"sim_day": day, "page": 1, "page_size": page_size, "total": 0, "pages": 0,
             "summary": {"flagged": 0, "inactive": 0, "module_median_7d": None}, "alerts": []}
    if day is None:
        return empty
    rows = [r._asdict() for r in cassandra_session().execute(
        "SELECT id_student, days_inactive, clicks_7d, module_median_7d, reason, updated_at "
        "FROM alerts_by_module WHERE code_module = %s AND code_presentation = %s AND sim_day = %s",
        (module, presentation, day),
    )]
    if not rows:
        return empty
    summary = {
        "flagged": len(rows),
        "inactive": sum(r["reason"] != "low_activity" for r in rows),
        "module_median_7d": rows[0]["module_median_7d"],
    }
    matches = sorted(
        (r for r in rows if student in str(r["id_student"])),
        key=lambda r: (-r["days_inactive"], r["clicks_7d"], r["id_student"]),
    )
    pages = -(-len(matches) // page_size)
    page = min(page, max(pages, 1))
    return {
        "sim_day": day, "page": page, "page_size": page_size, "total": len(matches), "pages": pages,
        "summary": summary, "alerts": matches[(page - 1) * page_size: page * page_size],
    }


@app.get("/api/activity/{id_student}")
def activity(id_student: int, module: str, presentation: str) -> list[dict]:
    """One student's daily clicks in one class, as streamed so far."""
    rows = cassandra_session().execute(
        "SELECT sim_day, sum_click, n_materials FROM activity_by_enrolment "
        "WHERE id_student = %s AND code_module = %s AND code_presentation = %s",
        (id_student, module, presentation),
    )
    return [r._asdict() for r in rows]


# --- BR2: submission status (Cassandra; assessment list from Gold) -----------


@app.get("/api/assessments")
def assessments(module: str, presentation: str) -> list[dict]:
    return spark_sql(
        "SELECT id_assessment, assessment_type, seq_in_type, deadline, deadline_imputed, weight "
        "FROM gold.dim_assessment WHERE code_module = %(m)s AND code_presentation = %(p)s "
        "ORDER BY deadline, id_assessment",
        {"m": module, "p": presentation},
    )


@app.get("/api/assessments/{id_assessment}/status")
def assessment_status(id_assessment: int) -> dict:
    """Students of one assessment grouped by status, as of the latest streamed day."""
    rows = cassandra_session().execute(
        "SELECT status, id_student, deadline, date_submitted, score "
        "FROM submission_status_by_assessment WHERE id_assessment = %s",
        (id_assessment,),
    )
    groups: dict[str, list[dict]] = {}
    for r in rows:
        groups.setdefault(r.status, []).append(r._asdict())
    return {"id_assessment": id_assessment, "counts": {k: len(v) for k, v in groups.items()}, "students": groups}


# --- BR3: student progress against cohort and passing group (Gold) ---------


@app.get("/api/students")
def students(module: str, presentation: str, limit: int = Query(50, le=500)) -> list[int]:
    rows = spark_sql(
        "SELECT id_student FROM gold.dim_student WHERE code_module = %(m)s AND code_presentation = %(p)s "
        f"ORDER BY id_student LIMIT {int(limit)}",
        {"m": module, "p": presentation},
    )
    return [r["id_student"] for r in rows]


@app.get("/api/students/{id_student}/progress")
def progress(id_student: int, module: str, presentation: str) -> list[dict]:
    """Weekly lines: the student, the class quartiles, and the passing-group quartiles."""
    rows = spark_sql(
        """
        SELECT s.week, s.clicks_week, s.clicks_cum, s.avg_score_cum, s.is_registered,
               c.clicks_week_p25, c.clicks_week_p50, c.clicks_week_p75,
               c.clicks_cum_p25, c.clicks_cum_p50, c.clicks_cum_p75, c.avg_score_cum_p50,
               b.clicks_week_p50 AS bench_clicks_week_p50, b.clicks_cum_p50 AS bench_clicks_cum_p50,
               b.avg_score_cum_p50 AS bench_avg_score_cum_p50, b.source_presentations
        FROM gold.mart_student_weekly s
        LEFT JOIN gold.mart_cohort_weekly c
          ON c.code_module = s.code_module AND c.code_presentation = s.code_presentation AND c.week = s.week
        LEFT JOIN gold.mart_success_benchmark b
          ON b.code_module = s.code_module AND b.code_presentation = s.code_presentation AND b.week = s.week
        WHERE s.id_student = %(s)s AND s.code_module = %(m)s AND s.code_presentation = %(p)s
        ORDER BY s.week
        """,
        {"s": id_student, "m": module, "p": presentation},
    )
    if not rows:
        raise HTTPException(404, "no such enrolment")
    return rows


# --- BR4: material usage (Gold) ----------------------------------------------


@app.get("/api/materials/least-used")
def least_used(module: str, presentation: str, limit: int = Query(5, le=100)) -> list[dict]:
    return spark_sql(
        "SELECT id_site, activity_type, n_students, usage_rate, total_clicks, usage_rate_passed, "
        "usage_rate_not_passed, week_from, week_to, first_week, last_week "
        "FROM gold.mart_material_summary WHERE code_module = %(m)s AND code_presentation = %(p)s "
        f"ORDER BY n_students, total_clicks, id_site LIMIT {int(limit)}",
        {"m": module, "p": presentation},
    )


@app.get("/api/materials/by-type")
def materials_by_type(module: str, presentation: str) -> list[dict]:
    return spark_sql(
        "SELECT activity_type, count(*) AS n_materials, sum(total_clicks) AS total_clicks, "
        "sum(CASE WHEN n_students = 0 THEN 1 ELSE 0 END) AS n_unused, avg(usage_rate) AS avg_usage_rate "
        "FROM gold.mart_material_summary WHERE code_module = %(m)s AND code_presentation = %(p)s "
        "GROUP BY activity_type ORDER BY total_clicks DESC",
        {"m": module, "p": presentation},
    )


@app.get("/api/materials/success-gap")
def success_gap(module: str, presentation: str, limit: int = Query(10, le=100)) -> list[dict]:
    """Materials used much more by students who passed than by those who did not."""
    return spark_sql(
        "SELECT id_site, activity_type, usage_rate_passed, usage_rate_not_passed, usage_rate_gap "
        "FROM gold.mart_material_summary WHERE code_module = %(m)s AND code_presentation = %(p)s "
        f"AND n_students > 0 ORDER BY usage_rate_gap DESC LIMIT {int(limit)}",
        {"m": module, "p": presentation},
    )


# --- BR5: risk scores (Cassandra; model metrics from Gold) -------------------


@app.get("/api/risk")
def risk(module: str, presentation: str, week: int = 4, limit: int = Query(20, le=1000)) -> list[dict]:
    rows = cassandra_session().execute(
        "SELECT id_student, risk_score, model_version, snapshot_day FROM risk_by_module "
        "WHERE code_module = %s AND code_presentation = %s AND week = %s",
        (module, presentation, week),
    )
    return sorted((r._asdict() for r in rows), key=lambda r: -r["risk_score"])[:limit]


@app.get("/api/model-metrics")
def model_metrics() -> list[dict]:
    return spark_sql("SELECT * FROM gold.model_metrics ORDER BY week, model")


# --- BR6: outcomes by student group (Gold star schema) -----------------------


@app.get("/api/outcomes")
def outcomes(
    dimension: str = "imd_band", module: str | None = None, presentation: str | None = None
) -> list[dict]:
    """Final-result rates per group of `dimension`, optionally for one module or class."""
    if dimension not in OUTCOME_DIMENSIONS:
        raise HTTPException(400, f"dimension must be one of {OUTCOME_DIMENSIONS}")
    where, params = [], {}
    if module:
        where.append("f.code_module = %(m)s")
        params["m"] = module
    if presentation:
        where.append("f.code_presentation = %(p)s")
        params["p"] = presentation
    return spark_sql(
        f"""
        SELECT coalesce(s.{dimension}, 'unknown') AS grp, count(*) AS n,
               avg(CASE WHEN f.final_result = 'Withdrawn' THEN 1D ELSE 0D END) AS withdrawn_rate,
               avg(CASE WHEN f.final_result = 'Fail' THEN 1D ELSE 0D END) AS fail_rate,
               avg(CASE WHEN f.final_result = 'Pass' THEN 1D ELSE 0D END) AS pass_rate,
               avg(CASE WHEN f.final_result = 'Distinction' THEN 1D ELSE 0D END) AS distinction_rate
        FROM gold.fact_enrollment_outcome f
        JOIN gold.dim_student s
          ON s.id_student = f.id_student AND s.code_module = f.code_module
         AND s.code_presentation = f.code_presentation
        {"WHERE " + " AND ".join(where) if where else ""}
        GROUP BY coalesce(s.{dimension}, 'unknown') ORDER BY grp
        """,
        params or None,
    )


@app.get("/api/outcomes/withdrawal-timing")
def withdrawal_timing(module: str | None = None, presentation: str | None = None) -> list[dict]:
    """Withdrawals per week of the presentation (from date_unregistration)."""
    where, params = ["final_result = 'Withdrawn'", "date_unregistration IS NOT NULL"], {}
    if module:
        where.append("code_module = %(m)s")
        params["m"] = module
    if presentation:
        where.append("code_presentation = %(p)s")
        params["p"] = presentation
    return spark_sql(
        "SELECT floor(date_unregistration / 7) AS week, count(*) AS n FROM gold.fact_enrollment_outcome "
        f"WHERE {' AND '.join(where)} GROUP BY floor(date_unregistration / 7) ORDER BY week",
        params,
    )
