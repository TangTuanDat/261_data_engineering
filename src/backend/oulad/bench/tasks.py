"""Acceptance tasks per business requirement (report result.tex, tab:effectiveness_tasks).

For each BR, the answer the application shows (read through its HTTP API, as the
browser does) is compared with an answer key computed by separate SQL on Silver. The
key does not reuse oulad.rules or the Gold tables, so a bug in the pipeline shows up as
a mismatch. Class FFF 2014J; BR1 needs the stream to have closed simulated day 40.

Run: python3 -m oulad.bench.tasks
"""

import json
import sys
import urllib.request

from oulad.config import settings
from oulad.spark import get_spark

API = "http://api:8000/api"
M, P = "FFF", "2014J"
DAY = 40
STUDENT, WEEK = 31296, 4
CLASS = f"code_module = '{M}' AND code_presentation = '{P}'"


def get(path: str):
    with urllib.request.urlopen(API + path, timeout=120) as resp:
        return json.load(resp)


def br1(spark) -> tuple[bool, str]:
    """Students of the class inactive for >= N days on day 40."""
    n = settings.alert_inactive_days
    key = {r[0] for r in spark.sql(f"""
        SELECT r.id_student FROM silver.student_registration r
        JOIN silver.courses c USING (code_module, code_presentation)
        LEFT JOIN (SELECT id_student, max(date) AS last_day FROM silver.student_vle
                   WHERE {CLASS} AND date <= {DAY} GROUP BY id_student) v USING (id_student)
        WHERE r.{CLASS.replace(' AND ', ' AND r.')}
          AND (r.date_registration IS NULL OR r.date_registration <= {DAY})
          AND (r.date_unregistration IS NULL OR r.date_unregistration > {DAY})
          AND {DAY} < c.module_presentation_length
          AND {DAY} - coalesce(v.last_day, -1) >= {n}""").collect()}
    shown, page, pages = set(), 1, 1
    while page <= pages:
        data = get(f"/alerts?module={M}&presentation={P}&day={DAY}&page={page}&page_size=200")
        shown |= {a["id_student"] for a in data["alerts"] if a["reason"] in ("inactive", "both")}
        pages, page = data["pages"], page + 1
    return shown == key, f"day {DAY}: key {len(key)} students, application {len(shown)}, differing {len(shown ^ key)}"


def br2(spark) -> tuple[bool, str]:
    """Students who have not submitted the class's first TMA (no unregistered or banked students)."""
    first = spark.sql(f"""SELECT id_assessment, date FROM silver.assessments
        WHERE {CLASS} AND assessment_type = 'TMA' ORDER BY date, id_assessment LIMIT 1""").first()
    # Submissions the replay has sent so far (the producer sends earlier ones on day -25).
    today = get("/clock")["sim_day"]
    key = {r[0] for r in spark.sql(f"""
        SELECT r.id_student FROM silver.student_registration r
        LEFT ANTI JOIN (SELECT id_student FROM silver.student_assessment
                        WHERE id_assessment = {first[0]} AND greatest(coalesce(date_submitted, -25), -25) <= {today}) s
          USING (id_student)
        WHERE r.{CLASS.replace(' AND ', ' AND r.')}
          AND (r.date_unregistration IS NULL OR r.date_unregistration > {first[1]})""").collect()}
    shown = {s["id_student"] for s in get(f"/assessments/{first[0]}/status")["students"].get("missing", [])}
    return shown == key, f"assessment {first[0]} (deadline {first[1]}): key {len(key)}, application {len(shown)}, differing {len(shown ^ key)}"


def br3(spark) -> tuple[bool, str]:
    """A student's cumulative clicks at week 4 and the class median."""
    end = WEEK * 7 + 6
    cum = spark.sql(f"""
        SELECT r.id_student, coalesce(sum(v.sum_click), 0) AS clicks
        FROM silver.student_registration r
        LEFT JOIN silver.student_vle v
          ON v.id_student = r.id_student AND v.code_module = r.code_module AND v.code_presentation = r.code_presentation
         AND v.date <= {end} AND NOT v.after_unregistration
        WHERE r.{CLASS.replace(' AND ', ' AND r.')}
          AND (r.date_registration IS NULL OR r.date_registration <= {end})
          AND (r.date_unregistration IS NULL OR r.date_unregistration > {end})
        GROUP BY r.id_student""")
    cum.createOrReplaceTempView("cum")
    mine, median = spark.sql(f"""SELECT (SELECT clicks FROM cum WHERE id_student = {STUDENT}),
                                        percentile(clicks, 0.5) FROM cum""").first()
    row = next(r for r in get(f"/students/{STUDENT}/progress?module={M}&presentation={P}") if r["week"] == WEEK)
    ok = row["clicks_cum"] == mine and abs(row["clicks_cum_p50"] - median) < 1e-9
    return ok, (f"student {STUDENT} week {WEEK}: key {mine} clicks vs class median {median}; "
                f"application {row['clicks_cum']} vs {row['clicks_cum_p50']}")


def br4(spark) -> tuple[bool, str]:
    """The five least-used materials of the class."""
    key = [r[0] for r in spark.sql(f"""
        SELECT m.id_site FROM silver.vle m
        LEFT JOIN (SELECT id_site, count(DISTINCT id_student) AS n, sum(sum_click) AS clicks FROM silver.student_vle
                   WHERE {CLASS} AND NOT after_unregistration GROUP BY id_site) u USING (id_site)
        WHERE m.{CLASS.replace(' AND ', ' AND m.')}
        ORDER BY coalesce(u.n, 0), coalesce(u.clicks, 0), m.id_site LIMIT 5""").collect()]
    shown = [r["id_site"] for r in get(f"/materials/least-used?module={M}&presentation={P}&limit=5")]
    return shown == key, f"key {key}, application {shown}"


def br5(_) -> tuple[bool, str]:
    """At week 4 the BR5 model ranks at-risk students better than the baseline."""
    rows = {r["model"]: r for r in get("/model-metrics") if r["week"] == WEEK}
    model, base = rows["logreg-v1"], rows["baseline-clicks"]
    ok = model["auc_roc"] > base["auc_roc"] and model["auc_pr"] > base["auc_pr"] and model["recall_top10"] > base["recall_top10"]
    return ok, (f"AUC-ROC {model['auc_roc']:.3f} vs {base['auc_roc']:.3f}, AUC-PR {model['auc_pr']:.3f} vs {base['auc_pr']:.3f}, "
                f"recall top 10% {model['recall_top10']:.3f} vs {base['recall_top10']:.3f}")


def br6(spark) -> tuple[bool, str]:
    """Withdrawal rate of the lowest and the highest IMD band, all modules."""
    key = {r[0]: r[1] for r in spark.sql("""
        SELECT imd_band, avg(CASE WHEN final_result = 'Withdrawn' THEN 1D ELSE 0D END)
        FROM silver.student_info WHERE imd_band IN ('0-10%', '90-100%') GROUP BY imd_band""").collect()}
    shown = {r["grp"]: r["withdrawn_rate"] for r in get("/outcomes?dimension=imd_band") if r["grp"] in key}
    ok = shown.keys() == key.keys() and all(abs(shown[b] - float(key[b])) < 1e-9 for b in key)
    return ok, ", ".join(f"{b}: key {float(key[b]):.4f}, application {shown.get(b, float('nan')):.4f}" for b in sorted(key))


def main() -> None:
    spark = get_spark("oulad-tasks")
    failed = 0
    for name, task in (("BR1", br1), ("BR2", br2), ("BR3", br3), ("BR4", br4), ("BR5", br5), ("BR6", br6)):
        ok, detail = task(spark)
        failed += not ok
        print(f"{'PASS' if ok else 'FAIL'} {name}: {task.__doc__}\n     {detail}", flush=True)
    spark.stop()
    sys.exit(failed)


if __name__ == "__main__":
    main()
