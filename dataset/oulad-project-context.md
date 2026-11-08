# Dataset: Open University Learning Analytics Dataset (OULAD)

## Sources

- **UCI ML Repository (id 349):** https://archive.ics.uci.edu/dataset/349
- **Local copy:** the CSV files are downloaded manually and placed in the project directory.
- **License:** CC BY 4.0. Credit is required.
- **Citation:** Kuzilek J., Hlosta M., Zdrahal Z. *Open University Learning Analytics dataset.* Scientific Data 4:170171 (2017). doi:10.1038/sdata.2017.171. UCI DOI: 10.24432/C5KK69.

## Overview

- **Source:** anonymised data from The Open University (UK), a distance-learning university.
- **Content:** demographics, registrations, assessment results, and Virtual Learning Environment (VLE) clickstream. The clickstream is aggregated as daily click counts per student per material.
- **Scale:**
  - 7 modules (`AAA`–`GGG`), 22 module-presentations
  - 32,593 students
  - about 10.6 million rows of VLE interactions
- **Anonymisation:** k-anonymity (k = 5, ARX tool); age and IMD generalised into bands; dates made relative to the presentation start. The Scientific Data paper does not mention l-diversity.
- **Presentations:** coded as year + letter. `B` starts in February and `J` in October, giving `2013B`, `2013J`, `2014B`, `2014J`. B and J presentations may be structured differently, so analyse them separately where possible.
- **Format:** CSV tables linked by keys. `studentVle.csv` is about 433 MB. The other files range from a few KB to about 5 MB.

## Tables

| Table | Grain | Key columns | Other columns |
|---|---|---|---|
| `courses.csv` | module-presentation | `code_module`, `code_presentation` | `module_presentation_length` (days) |
| `assessments.csv` | assessment | `id_assessment`, `code_module`, `code_presentation` | `assessment_type` (TMA = tutor-marked, CMA = computer-marked, Exam), `date` (deadline, days from start), `weight` (%) |
| `vle.csv` | VLE material | `id_site`, `code_module`, `code_presentation` | `activity_type` (e.g. resource, oucontent, forumng, quiz, url, subpage, homepage, …), `week_from`, `week_to` (planned usage weeks) |
| `studentInfo.csv` | student × module-presentation | `id_student`, `code_module`, `code_presentation` | `gender`, `region`, `highest_education`, `imd_band` (deprivation band), `age_band`, `num_of_prev_attempts`, `studied_credits`, `disability`, `final_result` (Distinction / Pass / Fail / Withdrawn) |
| `studentRegistration.csv` | student × module-presentation | `id_student`, `code_module`, `code_presentation` | `date_registration`, `date_unregistration` (empty if the student did not unregister) |
| `studentAssessment.csv` | student × assessment | `id_assessment`, `id_student` | `date_submitted`, `is_banked` (result carried over from a previous presentation), `score` (0–100) |
| `studentVle.csv` | student × material × day | `id_student`, `id_site`, `code_module`, `code_presentation`, `date` | `sum_click` (clicks that day) |

## Data quality notes and quirks

- **Relative dates.** All dates are integers counting days from the start of the module-presentation, where day 0 is the start. Negative values are events before the start, such as early registration or pre-course VLE access.
- **Missing exam dates.** If an exam's date is missing, the exam is at the end of the last week of the presentation.
- **Composite student key.** A student can appear in several module-presentations, so the student key is `(id_student, code_module, code_presentation)`.
- **Missing values.** Coded as the literal `?` in the CSVs, not as empty fields. They occur in `imd_band` (1,111), `score` (173), assessment `date` (11 exams), `date_registration` (45) and `date_unregistration` (22,521). A missing `date_unregistration` is expected for students who did not unregister.
- **Banked results.** Rows with `is_banked = 1` are results carried over from a previous presentation.
- **Class imbalance in `final_result`.** Pass 37.9% (12,361), Withdrawn 31.2% (10,156), Fail 21.6% (7,052), Distinction 9.3% (3,024). Distinction is the minority class; Fail + Withdrawn together are 52.8%.
- **Assessment weights.** Exams are typically weighted 100% on their own. The weights of the other assessments in a presentation sum to 100%, except in module GGG, where they sum to 0. CCC-2014B and CCC-2014J each have two exams.
