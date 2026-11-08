"""Profile OULAD CSVs with the stdlib only.

Usage: python3 -I scripts/profile_oulad.py dataset > profile.json
The numbers in report/Sections/data.tex come from this output.
"""
import csv
import json
import os
import sys
from collections import Counter, defaultdict

D = sys.argv[1]
out = {}


def rows(name):
    with open(os.path.join(D, name), newline="") as fh:
        yield from csv.DictReader(fh)


def basic(name, int_cols=()):
    n = 0
    q = Counter()
    rng = {c: [None, None] for c in int_cols}
    neg = Counter()
    for r in rows(name):
        n += 1
        for k, v in r.items():
            if v in ("?", ""):
                q[k] += 1
            elif k in rng:
                x = int(float(v))
                lo, hi = rng[k]
                rng[k] = [x if lo is None else min(lo, x), x if hi is None else max(hi, x)]
                if x < 0:
                    neg[k] += 1
    return {"rows": n, "missing": dict(q), "ranges": rng, "negatives": dict(neg)}


out["courses"] = basic("courses.csv", ["module_presentation_length"])
out["courses"]["modules"] = sorted({r["code_module"] for r in rows("courses.csv")})
out["courses"]["presentations"] = dict(Counter(r["code_presentation"] for r in rows("courses.csv")))

out["assessments"] = basic("assessments.csv", ["date", "weight"])
at = Counter()
at_nodate = Counter()
for r in rows("assessments.csv"):
    at[r["assessment_type"]] += 1
    if r["date"] in ("?", ""):
        at_nodate[r["assessment_type"]] += 1
out["assessments"]["types"] = dict(at)
out["assessments"]["missing_date_by_type"] = dict(at_nodate)

out["vle"] = basic("vle.csv", ["week_from", "week_to"])
out["vle"]["activity_types"] = dict(Counter(r["activity_type"] for r in rows("vle.csv")).most_common())

info = basic("studentInfo.csv", ["num_of_prev_attempts", "studied_credits"])
fr = Counter()
cols = ["gender", "region", "highest_education", "imd_band", "age_band", "disability"]
dist = {c: Counter() for c in cols}
keys = Counter()
students = set()
for r in rows("studentInfo.csv"):
    fr[r["final_result"]] += 1
    for c in cols:
        dist[c][r[c]] += 1
    keys[(r["id_student"], r["code_module"], r["code_presentation"])] += 1
    students.add(r["id_student"])
info["final_result"] = dict(fr)
info["final_result_pct"] = {k: round(100 * v / info["rows"], 1) for k, v in fr.items()}
info["distributions"] = {c: dict(dist[c].most_common()) for c in cols}
info["distinct_students"] = len(students)
info["duplicate_composite_keys"] = sum(1 for v in keys.values() if v > 1)
info["students_in_multiple_module_presentations"] = sum(
    1 for v in Counter(k[0] for k in keys).values() if v > 1)
out["studentInfo"] = info

reg = basic("studentRegistration.csv", ["date_registration", "date_unregistration"])
unreg = {}
for r in rows("studentRegistration.csv"):
    if r["date_unregistration"] not in ("?", ""):
        unreg[(r["id_student"], r["code_module"], r["code_presentation"])] = int(r["date_unregistration"])
cross = Counter()
for r in rows("studentInfo.csv"):
    has = (r["id_student"], r["code_module"], r["code_presentation"]) in unreg
    cross[r["final_result"] + (" with" if has else " without") + " unregistration"] += 1
reg["final_result_vs_unregistration"] = dict(cross)
out["studentRegistration"] = reg

weights = Counter()
exams = Counter()
for r in rows("assessments.csv"):
    mp = r["code_module"] + "-" + r["code_presentation"]
    if r["assessment_type"] == "Exam":
        exams[mp] += 1
    else:
        weights[mp] += float(r["weight"])
out["assessments"]["non_exam_weight_sum_per_presentation"] = dict(sorted(weights.items()))
out["assessments"]["presentations_with_multiple_exams"] = {k: v for k, v in exams.items() if v > 1}

sa = basic("studentAssessment.csv", ["date_submitted", "score"])
banked = 0
for r in rows("studentAssessment.csv"):
    banked += r["is_banked"] == "1"
sa["banked_rows"] = banked
out["studentAssessment"] = sa

# studentVle: stream once
n = 0
clicks = 0
dmin = dmax = None
neg_days = 0
seen = set()
dup_keys_set = set()
dup_extra = 0
per_mp = Counter()
cmax = 0
after_unreg = 0
after_unreg_keys = set()
for r in rows("studentVle.csv"):
    n += 1
    c = int(r["sum_click"])
    clicks += c
    cmax = max(cmax, c)
    d = int(r["date"])
    dmin = d if dmin is None else min(dmin, d)
    dmax = d if dmax is None else max(dmax, d)
    neg_days += d < 0
    h = hash((r["id_student"], r["code_module"], r["code_presentation"], r["id_site"], r["date"]))
    if h in seen:
        dup_extra += 1
        dup_keys_set.add(h)
    else:
        seen.add(h)
    per_mp[r["code_module"] + "-" + r["code_presentation"]] += 1
    enrol = (r["id_student"], r["code_module"], r["code_presentation"])
    u = unreg.get(enrol)
    if u is not None and d > u:
        after_unreg += 1
        after_unreg_keys.add(enrol)
dup_keys = len(dup_keys_set)
out["studentVle"] = {
    "rows": n,
    "total_sum_click": clicks,
    "max_sum_click": cmax,
    "date_range": [dmin, dmax],
    "rows_with_negative_date": neg_days,
    "distinct_student_site_day_keys": len(seen),
    "keys_with_duplicates": dup_keys,
    "extra_duplicate_rows": dup_extra,
    "rows_after_unregistration": after_unreg,
    "enrolments_with_rows_after_unregistration": len(after_unreg_keys),
    "rows_per_module_presentation": dict(sorted(per_mp.items())),
}

print(json.dumps(out, indent=1, ensure_ascii=False))
