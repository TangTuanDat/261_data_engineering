# OULAD in the published literature: characteristics, data quality, early-risk prediction

Source-type legend: [PR] = peer-reviewed; [PP] = preprint (arXiv, not stated as peer-reviewed); [INF] = informal (student report, notebook, GitHub). [LOCAL] = figure I computed on the project's own copy of the dataset in `dataset/` (Python/coreutils, 2026-11-07); these are re-checkable with the pipeline, not literature citations.

## 1. What Kuzilek, Hlosta & Zdrahal (2017) describe

### Takeaway
The OULAD descriptor (Scientific Data 4:170171, DOI 10.1038/sdata.2017.171) documents 7 linked CSV tables covering 32,593 student enrolments in 22 presentations of 7 modules (2013–2014). Identifiers were removed, dates were made relative to presentation start, and ARX k-anonymity (k = 5) was applied. The paper does **not** mention l-diversity and gives **no** final_result distribution. The licence is CC BY 4.0.

### Cited Findings
- Citation: Kuzilek J., Hlosta M., Zdrahal Z. (2017). "Open University Learning Analytics dataset". *Scientific Data* 4:170171. DOI 10.1038/sdata.2017.171; PMCID PMC5704676. Data DOI (figshare): 10.6084/m9.figshare.5081998.v1 [PR] — [PMC full text](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Counts: 32,593 students (38,239 before anonymisation); 7 modules (4 STEM, 3 Social Sciences); 22 module-presentations; assessments 206 rows; studentAssessment 173,912 rows; vle 6,364 rows; studentVle 10,655,280 rows [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Schema (7 tables, joined on id_student, code_module + code_presentation, id_assessment, id_site) [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/):
  - `studentInfo` (32,593): code_module, code_presentation, id_student, gender, region, highest_education, imd_band, age_band, num_of_prev_attempts, studied_credits, disability, final_result
  - `courses` (22): code_module, code_presentation, length (days). Note: the CSV header is `module_presentation_length` [LOCAL]
  - `studentRegistration` (32,593): code_module, code_presentation, id_student, date_registration, date_unregistration (empty for students who completed)
  - `assessments` (206): code_module, code_presentation, id_assessment, assessment_type (TMA = tutor-marked, CMA = computer-marked, Exam), date (cut-off day), weight
  - `studentAssessment` (173,912): id_assessment, id_student, date_submitted, is_banked (result transferred from a previous presentation), score (0–100)
  - `studentVle` (10,655,280): code_module, code_presentation, id_student, id_site, date, sum_click (clicks on that material that day)
  - `vle` (6,364): id_site, code_module, code_presentation, activity_type, week_from, week_to (planned usage weeks)
- Module domains and sizes (Table 1): Social Sciences: AAA (2 presentations, 748 students), BBB (4, 7,909), GGG (3, 2,534). STEM: CCC (2, 4,434), DDD (4, 6,272), EEE (3, 2,934), FFF (4, 7,762) [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Presentation codes: year + letter for the start month. "B" = February and "J" = October (example: 2013J started October 2013). The authors warn that B and J presentations may differ and should be analysed separately [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). The UCI `OULAD.names` file states the same explicitly ("start in February and October - they are marked by "B" and "J" respectively") [LOCAL file `dataset/OULAD.names`]
- Collection: extracted from the OU data warehouse (SAS-based), which aggregates university systems. Three data types: demographic, performance, and learning behaviour (VLE logs). Selection criteria: modules with >500 students, ≥2 presentations, VLE data available, and a significant number of failing students. Years covered: 2013 and 2014 [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Anonymisation: direct identifiers removed; module names replaced by semantic-free codes; dates made relative to the presentation start; IDs randomly reassigned. Quasi-identifiers were gender, IMD band, highest education, age, region and disability. ARX v3.2.1 used with k-anonymity k = 5, suppression limit 0.7, outlier removal capped at 20% of records, average re-identification risk 0.05. Age and IMD band were generalised into bands. **No l-diversity is mentioned** [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Quirks documented by the authors: score < 40 = Fail; **exam results are usually missing** because they are used directly for final marking; if an exam cut-off date is missing, it is in the last week of the presentation; non-exam assessment weights sum to 100% and the exam weight is 100%; withdrawn students have final_result = "Withdrawn" [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Technical validation: module CCC was compared against 2015 data with chi-squared and Wilcoxon rank-sum tests, p ≈ 0.15–0.93, no significant differences. The largest visible shift was in IMD band, which the authors attribute to postcode changes [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Licence and distribution: CC BY 4.0 (metadata CC0). Available from analyse.kmi.open.ac.uk/open_dataset, the UCI ML Repository (CSV; archive.ics.uci.edu/dataset/349), and an R package on GitHub (jakubkuzilek/oulad) [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- final_result distribution (not in the paper): Pass 12,361 (37.9%), Withdrawn 10,156 (31.2%), Fail 7,052 (21.6%), Distinction 3,024 (9.3%); total 32,593 [LOCAL]. With "at risk" defined as Fail + Withdrawn, that is 17,208 / 32,593 = 52.8%. This matches the 52.8% unsuccessful / 47.2% successful split reported by Lê et al. 2026 [PP] — [arXiv 2605.25794](https://arxiv.org/html/2605.25794)
- Other dataset facts [LOCAL]: 28,785 distinct id_student values, so 3,538 students have more than one enrolment row. Disability Y = 3,164 (9.7%). Age bands: 0-35 = 22,944; 35-55 = 9,433; 55<= = 216. Assessment types: TMA 106, CMA 76, Exam 24. 20 distinct activity_type values in `vle`. Presentation lengths are 234–269 days. Total clicks across studentVle: 39,605,099.

### Inferences
- Report framing: OULAD is a de-identified extract of an operational data warehouse. That makes it a realistic "source system export" for a DE pipeline: multi-table, relational keys, one large fact-like log (studentVle, about 10.7 M rows, ~454 MB CSV) plus small dimension-like tables.
- Because anonymisation generalised age and IMD into bands, equity analyses can only work at band granularity. Exact age or income cannot be recovered.
- final_result is imbalanced across 4 classes (Distinction only 9.3%). The binary at-risk target (Fail + Withdrawn) is roughly balanced (52.8/47.2) overall, but balance varies by module.

### Gaps
- The Scientific Data paper does not report the final_result distribution, so figures above come from the local copy and the Lê et al. preprint.
- No mention of l-diversity was found in the paper. Do not claim l-diversity in the report.
- The UCI and analyse.kmi.open.ac.uk pages were not fetched directly. Their URLs come from the paper's availability statement.

## 2. Known data-quality quirks

### Takeaway
Most quirks are confirmed by the paper or by direct counts on the local copy; only a few have peer-reviewed discussions. A pipeline must handle: "?" as the missing-value token; relative (and negative) day indices; missing exam dates and exam scores; 1,111 missing imd_band values plus an inconsistent label ("10-20" without "%"); banked assessments; about 2.2 M duplicate key rows in studentVle; repeat enrolments; VLE activity after unregistration; withdrawn students without an unregistration date; and assessment-weight anomalies (GGG non-exam weights = 0, CCC with two exams).

### Cited Findings
- Relative dates: all dates are day offsets from the presentation start [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). VLE timestamps can be negative because of pre-course activity [PP] — [arXiv 2605.25794](https://arxiv.org/html/2605.25794). [LOCAL] studentVle `date` ranges from −25 to 269; 688,988 rows (6.5%) have date < 0.
- Missing-value coding [LOCAL]: missing values are the literal string `"?"` (never an empty string). Counts of `"?"`: studentInfo 1,111 rows (all imd_band); assessments 11 (all Exam dates); studentAssessment 173 (score); studentRegistration 22,560 lines (mostly date_unregistration, which is "?" for the 22,521 non-unregistered enrolments, plus 45 missing date_registration); vle 5,243 (week_from/week_to missing for 5,243 of 6,364 sites, 82%).
- Missing exam dates: the paper says a missing exam cut-off means the last week of the presentation [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). [LOCAL] 11 of 24 exams have date "?" (all AAA, BBB and CCC exams, plus DDD 2014J).
- Missing exam scores: "exam results are usually missing" [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). [LOCAL] only 4,959 of 173,912 studentAssessment rows are exam submissions.
- imd_band: 1,111 missing ("?") [LOCAL]. The band label "10-20" lacks the "%" used by all other bands ("20-30%", "30-40%", ...), so categorical encoders need a normalisation step [LOCAL]. Published handling varies: one study keeps missing IMD as a separate category [PR] — [Omarbekova et al. 2026, PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC13180839/); another drops imd_band and incomplete rows [PP] — [Howard 2025, arXiv 2501.08366](https://arxiv.org/html/2501.08366v2). The paper attributes IMD distribution shifts to postcode changes [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/).
- Banked assessments: `is_banked` marks results carried over from a previous presentation [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). [LOCAL] 1,909 banked rows. Their date_submitted does not reflect activity in the current presentation, so they must be excluded or flagged in time-cut features.
- Duplicate studentVle rows: [LOCAL] 1,614,505 (module, presentation, student, site, date) keys appear more than once, giving 2,195,960 surplus rows. Collapsing by summing sum_click yields 8,459,320 rows. An informal report did exactly this and got the same 10,655,280 → 8,459,320 reduction; it also capped sum_click at 1,000, removing 26 rows [INF] — [Homewood DSRM report](https://charliehomewood.github.io/website/assets/project_files/pdf/dsrm_a1_report.pdf). The official definition of sum_click is clicks "in that day", which implies one row per student/site/day [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). Some projects drop duplicates instead of summing, which undercounts clicks [INF] — [tranmink/OULAD GitHub](https://github.com/tranmink/OULAD/).
- Students in multiple presentations: [LOCAL] 32,593 enrolment rows but 28,785 distinct students, so 3,538 students repeat (num_of_prev_attempts also records this). The ouladFormat package lets users keep or remove repeat students and always removes them when combining all presentations [PP] — [Howard 2025](https://arxiv.org/html/2501.08366v2). Aljohani et al. 2019 list "did not cater to repeating students" as a limitation [PR] — [IDEAS/RePEc record, Sustainability 11(24):7238](https://ideas.repec.org/a/gam/jsusta/v11y2019i24p7238-d298780.html).
- Withdrawn students' data after withdrawal: [LOCAL] 29,440 studentVle rows dated after the student's date_unregistration, across 1,279 enrolments. 93 Withdrawn students have no date_unregistration, and 9 students with an unregistration date have final_result = Fail (not Withdrawn). 2,988 of 10,156 Withdrawn enrolments (29%) have no VLE rows at all. One student unregistered on day −8 and has no assessment data [PP] — [Howard 2025](https://arxiv.org/html/2501.08366v2).
- Assessment weight inconsistencies: the paper says non-exam weights sum to 100 [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/). [LOCAL] this holds for 19 presentations, but in GGG 2013J/2014B/2014J the non-exam weights sum to **0** (all CMAs/TMAs are weight 0). CCC 2014B and 2014J each have **two** Exam rows with weight 100.
- Missing registration date: [LOCAL] 45 enrolments have date_registration = "?".
- Reproducibility concern: citing Mihaescu & Popescu, Howard notes that studies running the same analysis on OULAD "may acquire different results owing to how the data are cleaned and preprocessed" [PP] — [arXiv 2501.08366](https://arxiv.org/html/2501.08366v2). One peer-reviewed study reports 29,570 students in one section and outcome counts summing to 29,572, inconsistent with its abstract's "over 32,000" [PR] — [Borna et al. 2024, Frontiers in Education, DOI 10.3389/feduc.2024.1421479](https://www.frontiersin.org/articles/10.3389/feduc.2024.1421479/full). This illustrates how preprocessing choices go unreported.

### Inferences
- These quirks justify explicit pipeline stages: (a) typed ingestion that maps "?" to NULL; (b) a dedup/aggregation step on studentVle (sum by key), which shrinks the largest table by 20.6%; (c) label normalisation for imd_band; (d) a calendar dimension per presentation for relative days, including negative ones; (e) flags for banked rows, repeat enrolments and post-unregistration activity; (f) data-quality checks on assessment weights per presentation.
- Each [LOCAL] count can serve as a data-correctness test in the evaluation chapter (expected row counts before and after cleaning).

### Gaps
- I found no peer-reviewed paper that explicitly quantifies the studentVle duplicate rows. The figure is confirmed only locally and by an informal report.
- No published source found explaining *why* duplicate studentVle rows exist (e.g., multiple sessions per day). Treat summation as an assumption.
- No source documents the 9 "unregistered but Fail" enrolments or the GGG zero weights. Both are local findings only.
- Kaggle discussion threads were not retrieved.

## 3. Early fail/withdraw prediction on OULAD

### Takeaway
Under leakage-controlled weekly cutoffs, realistic ROC-AUC for Fail/Withdraw vs Pass/Distinction is about 0.72 at week 1, 0.81 at week 4 and 0.82 at week 5, rising to 0.86 at week 8 (GBDT). Full-course or loosely controlled studies report 0.90–0.95 AUC or 84–93% accuracy, but these are not early-warning numbers. VLE behaviour features dominate demographic features (AUC ~0.90 vs ~0.62).

### Cited Findings
Representative results (all on OULAD):

| # | Study | Type | Target | Timing | Features | Model | Metric |
|---|---|---|---|---|---|---|---|
| 1 | Lê, Abel, Laforge 2026, "When Can We Trust Early Warnings? Leakage-Excluded Early Outcome Prediction from LMS Interaction Logs" | [PP] | Fail+Withdrawn vs Pass+Distinction (52.8/47.2) | weekly cutoffs day 7…56 | clicks, active days, unique resources/types, daily stats; submissions, submission delay, avg score available by cutoff | LR, RF, ExtraTrees, GBDT, AdaBoost, SVM, kNN, NB, MLP | ROC-AUC: wk1 0.715 (RF), wk2 0.740, wk3 0.785 (GBDT), **wk4 0.806**, **wk5 0.821**, wk6 0.828, wk7 0.841, wk8 0.860; PR-AUC wk4 0.760; F1@0.5 at wk8 0.778 — [arXiv 2605.25794](https://arxiv.org/html/2605.25794) |
| 2 | Jha, Ghergulescu, Moldovan 2019, CSEDU, DOI 10.5220/0007767901540164 | [PR] conf. | dropout; pass/fail (non-dropouts) | whole course (no date attribute used) | 8 demographic, 2 assessment avgs, 40 VLE (sum clicks + visits × 20 activity types) | GBM, DRF, DL, GLM (H2O) | Dropout AUC: demographics 0.61–0.64; assessments up to 0.84; VLE ~0.88–0.90; all ~0.91 (GBM). Pass/fail AUC: demographics 0.62–0.65; VLE ~0.90; all 0.93 (GBM) — [SciTePress](https://www.scitepress.org/Papers/2019/77679/pdf/index.html) |
| 3 | Adnan et al. 2021, IEEE Access 9:7519–7539 | [PR] | at-risk (multi-class/ binary variants) | 0, 20, 40, 60, 80, 100% of course length | demographics, assessments, clickstream | RF best among several ML/DL | Accuracy reported to rise from ~0.59 at course start to ~0.91 at end (search-snippet figures, full text not retrieved) — [dblp](https://dblp.uni-trier.de/rec/journals/access/AdnanHAMRABK21.html) |
| 4 | Waheed et al. 2020, Computers in Human Behavior 104:106189 | [PR] | pass/fail, withdrawn/pass etc. | quarterly cutoffs over the course | hand-crafted VLE clickstream features + assessment, legacy data | deep ANN vs LR, SVM | ANN accuracy 84–93%; LR 79.82–85.60%; SVM 79.95–89.14% — [MMU e-space](https://e-space.mmu.ac.uk/624309) |
| 5 | Omarbekova et al. 2026, Frontiers in AI 9:1811886, DOI 10.3389/frai.2026.1811886 | [PR] | Fail vs Pass+Distinction (Withdrawn excluded; 22,437 instances; ~31% at-risk) | weeks 0–15 / 0–20 / 0–32 | weekly clicks (36 steps) + demographics | temporal-attention hybrid DL | ROC-AUC 0.912 (wk 0–15), 0.929 (0–20), 0.950 (0–32); weighted F1 0.874 / 0.886 / 0.901 — [PMC13180839](https://pmc.ncbi.nlm.nih.gov/articles/PMC13180839/) |
| 6 | Borna et al. 2024, Frontiers in Education 9, DOI 10.3389/feduc.2024.1421479 | [PR] | 4-class final_result | whole course | per-resource click quartiles + demographics + reg/unreg dates | RF, XGBoost, LR, DL, RNN | Accuracy RF 78.68%, XGB 77.33%, LR 66.48%; Withdrawn F1 0.98, Distinction F1 0.15 — [Frontiers](https://www.frontiersin.org/articles/10.3389/feduc.2024.1421479/full) |
| 7 | Rizvi, Rienties, Khoja 2019, Computers & Education 137:32–47, DOI 10.1016/j.compedu.2019.04.001 | [PR] | outcome from demographics | temporal (varies over course) | 6 demographics, 8,581 UK learners, 4 modules | decision trees | accuracy up to 83.14%, biased toward majority "Pass" — [ORO](https://oro.open.ac.uk/60672) |

- Day-based gradient boosting (2026 Turkish journal): test ROC-AUC 0.790 at day 28, rising from 0.747 at day 14 to 0.835 at day 56 [PR, from search snippet only] — [DergiPark](https://dergipark.org.tr/en/download/article-file/6000705)
- Aljohani, Fayoumi, Hassan 2019, Sustainability 11(24):7238, DOI 10.3390/su11247238: a deep LSTM on weekly clickstream; "prediction improved over weeks" and the LSTM beat baselines [PR] — [RePEc](https://ideas.repec.org/a/gam/jsusta/v11y2019i24p7238-d298780.html). Exact weekly numbers were not retrieved (MDPI returned 403).
- Hlosta, Zdrahal, Zendulka 2017, LAK'17 "Ouroboros", DOI 10.1145/3027385.3027449: trains models on the *current* presentation (self-learning) for courses without legacy data, using already-submitted assessments. Notes that "most of the students who fail the course withdraw in the first weeks", which motivates early identification. Flags class imbalance as a problem [PR] — [CORE PDF](https://core.ac.uk/download/83955564.pdf); [VUT record](https://www.vut.cz/en/rad/results/detail/134240)
- Leakage / point-in-time: Lê et al. apply "cutoff-first" truncation (filter every source by timestamp before joins and aggregation), assert feature provenance time ≤ cutoff, fit preprocessing on train only, and assume a score is observable once submitted, because OULAD lacks grade-release times. They use intentionally leaky variants as diagnostics [PP] — [arXiv 2605.25794](https://arxiv.org/html/2605.25794). Omarbekova et al. claim a day-150 cutoff, but their attention analysis highlights weeks 25–32, an internal inconsistency [PR] — [PMC13180839](https://pmc.ncbi.nlm.nih.gov/articles/PMC13180839/). Borna et al. include registration/unregistration dates as features, and Withdrawn reaches F1 0.98 [PR] — [Frontiers](https://www.frontiersin.org/articles/10.3389/feduc.2024.1421479/full). Inferred leakage: date_unregistration directly encodes the label (see Inferences). Jha et al. aggregate VLE over the whole course without using dates [PR] — [SciTePress](https://www.scitepress.org/Papers/2019/77679/pdf/index.html).
- Class imbalance handling: Omarbekova et al. use inverse-frequency class weights w_c = N/(k·n_c). At-risk recall was 0.7945 unweighted vs 0.7895 weighted, i.e. negligible gain [PR] — [PMC13180839](https://pmc.ncbi.nlm.nih.gov/articles/PMC13180839/). Lê et al. use stratified splits and report PR-AUC as more informative under imbalance, with no resampling [PP] — [arXiv 2605.25794](https://arxiv.org/html/2605.25794). Jha et al. and Borna et al. describe no imbalance handling [PR]. Distinction (9.3%) is the class models fail on (F1 0.00–0.15) [PR] — [Frontiers](https://www.frontiersin.org/articles/10.3389/feduc.2024.1421479/full). SMOTE use on OULAD was not confirmed in any source I retrieved.
- Secondary-citation figures (not verified against originals): Torkhani & Rezgui 2025 LSTM accuracy 0.834; Kalita et al. 2025 LSTM+SHAP accuracy/F1 0.88–0.90; Shayegan & Akhtari 2024 stacking 0.88–0.89; Althibyani 2024 0.87–0.88 [PR, as cited by] — [Omarbekova et al. 2026](https://pmc.ncbi.nlm.nih.gov/articles/PMC13180839/). Liu et al. 2023 (Education Sciences 13(1):17) report LSTM 90.25% on 5,341 OULAD students [PR, from search snippet] — [MDPI review record](https://www2.mdpi.com/2227-7102/13/1/17/review_report)
- Informal weekly-engagement LR baseline: AUC ≈ 0.65 at week 2 → 0.71 at week 6, with week 4 as the best trade-off [INF] — [GitHub early-risk-detection](https://gh.r-mj.com/zayedalmheiri/early-risk-detection)
- Systematic reviews: Jin, Wang, Song & So 2024 (AIED Companion) reviewed 17 OULAD prediction articles from 2017–2024, grouped into performance, at-risk and engagement prediction [PR] — [Ewha Pure](https://pure.ewha.ac.kr/en/publications/predictive-modelling-with-the-open-university-learning-analytics-/). Alhakbani & Alnassar 2022, "Open Learning Analytics: A Systematic Review of Benchmark Studies using OULAD" [PR] — [ACM DL, DOI 10.1145/3529399.3529413](https://dl.acm.org/doi/10.1145/3529399.3529413) (content not retrieved)

### Inferences
- For a week-4/5 early-risk requirement, a defensible benchmark target is ROC-AUC ≈ 0.80–0.82 with GBDT on point-in-time features (Lê et al.). Studies reporting > 0.90 typically use whole-course or later-week data, or exclude Withdrawn students.
- Leakage sources specific to OULAD that the pipeline must block in point-in-time feature tables: date_unregistration (it directly reveals Withdrawn); VLE rows after the cutoff or after unregistration; scores of assessments submitted after the cutoff; banked results; exam scores; final_result-derived fields. This argues for a feature-store / snapshot design keyed by (enrolment, cutoff_day).
- Because the at-risk binary target is roughly balanced overall, class weights matter less than in the 4-class problem. Report PR-AUC and recall for the at-risk class.

### Gaps
- Exact weekly numbers for Aljohani et al. 2019, Adnan et al. 2021 and Hassan et al. 2019 (LSTM withdrawal, Int. J. Intelligent Systems) could not be verified (publisher pages returned 403). Treat the Adnan 0.59→0.91 figures as unverified.
- Lê et al. 2026 is an arXiv preprint with no stated peer review. It is still the most methodologically explicit weekly benchmark found.
- No retrieved OULAD paper used SMOTE in a way I could verify.

## 4. Engagement vs outcome, and demographic/equity factors

### Takeaway
VLE engagement separates outcomes far better than demographics (AUC ~0.90 vs ~0.62 in Jha et al.). Among demographics, region, IMD (neighbourhood deprivation) and prior education matter most; gender and disability effects are trivial in decision-tree studies. Per-activity-type evidence specific to OULAD is thin in the peer-reviewed sources I could retrieve.

### Cited Findings
- VLE clicks + visits over 20 activity types gave dropout AUC ~0.88–0.90, vs 0.61–0.64 for demographics alone and up to 0.84 for assessment averages [PR] — [Jha et al. 2019](https://www.scitepress.org/Papers/2019/77679/pdf/index.html)
- Rizvi et al. 2019: across 8,581 UK learners in 4 OU modules, region, neighbourhood poverty level (IMD) and prior education were the strongest demographic predictors, in that order. Their influence varied over time and between courses; the link between outcome and gender or disability was trivial; accuracy reached 83.14% [PR] — [ORO](https://oro.open.ac.uk/60672); [IBA repository](https://ir.iba.edu.pk/faculty-research-articles/96)
- A 2023 ICBL paper on OULAD (Liang et al.) reports that neighbourhood poverty level, educational background, active learning days and interaction counts are positively associated with final results [PR, from search snippet] — [Lingnan record](https://scholars.ln.edu.hk/en/publications/investigating-demographics-andbehavioral-engagement-associated-wi/)
- Removing age, gender, region and IMD band (with imputation) lowered RF accuracy by only about 1 point [PR] — [Borna et al. 2024](https://www.frontiersin.org/articles/10.3389/feduc.2024.1421479/full)
- Engagement by outcome [LOCAL]: median total clicks per enrolment were Distinction 1,896, Pass 1,343, Fail 317, Withdrawn 89. Median active VLE days: 103 / 78 / 22 / 7. 2,988 Withdrawn and 374 Fail enrolments have zero VLE rows (vs 3 Pass, 0 Distinction).
- Click share by activity_type across all studentVle [LOCAL]: oucontent 28.3%, forumng 20.1%, quiz 17.6%, homepage 17.5%, subpage 8.6%, resource 2.8%.
- Non-OULAD context (not verified as OULAD): a clickstream study found that high-grade students spent more time on quizzes and forums, while low-grade students mostly viewed lectures [PP] — [arXiv 1809.04177](https://arxiv.org/pdf/1809.04177)

### Inferences
- The engagement gap appears very early: the median Withdrawn student has 7 active days in total, and 29% never touch the VLE. "No VLE activity by week N" is therefore a cheap, explainable risk rule that the pipeline can compute in streaming.
- Equity reporting by IMD band, disability and age band is feasible but limited by the k-anonymity banding and 1,111 missing IMD values. Missing IMD should be its own category, not dropped, to avoid biasing equity dashboards.

### Gaps
- I did not retrieve a peer-reviewed OULAD paper that ranks activity types (forum vs quiz vs oucontent) by predictive importance. The per-type statements above are local descriptives only.
- No retrieved OULAD source quantified disability or age effects with numbers beyond "trivial" (Rizvi et al.).

## 5. OULAD in big-data / data-engineering pipeline studies

### Takeaway
I found almost no peer-reviewed work that uses OULAD with Spark, Kafka or a published star-schema warehouse. The closest is a 2019 bachelor's thesis that built a Hadoop + Spark cluster for OU learning analytics. Waheed et al. frame OULAD as "VLE big data" but use ML, not DE tooling. A star schema / streaming design built on OULAD would therefore be a contribution, not a replication.

### Cited Findings
- A 2019 bachelor's thesis (Universidad de Las Palmas de Gran Canaria) planned, configured and started a Hadoop + Apache Spark cluster to run learning analytics on the Open University dataset. Spanish record, architecture details not retrieved [INF/academic thesis] — [ULPGC accedaCRIS](https://accedacris.ulpgc.es/handle/10553/69539?locale=en)
- Waheed et al. 2020 title the data "VLE big data" (Computers in Human Behavior 104:106189), with clickstream as the volume driver [PR] — [MMU e-space](https://e-space.mmu.ac.uk/624309)
- OULAD itself originates from the OU's SAS-based data warehouse [PR] — [PMC](https://pmc.ncbi.nlm.nih.gov/articles/PMC5704676/)
- Tooling layer: the ouladFormat R package (Howard 2025) and the authors' `oulad` R package exist as preprocessing helpers, not pipelines [PP] — [arXiv 2501.08366](https://arxiv.org/html/2501.08366v2)
- Industry analogue (education, not OULAD): Alef Education describes Spark Streaming landing raw learning events in S3, then Spark batch jobs building a star schema with learning-experience facts and student/grade/class dimensions [INF, company blog 2019] — [Medium/Alef Education](https://medium.com/alef-education/continuous-data-processing-with-star-schema-data-warehouse-using-apache-spark-73c5fdf9cefa)
- Industry talk: Kafka as the data bus, Spark Streaming for fact/dimension processing, Kudu as the star-schema store [INF, Strata NY 2018] — [O'Reilly](https://conferences.oreilly.com/strata/strata-ny-2018/public/schedule/detail/68999)

### Inferences
- Natural OULAD star schema (my design inference, not published): fact_vle_daily (grain: enrolment × site × day, after dedup ~8.46 M rows), fact_assessment_submission, fact_enrolment_outcome; dimensions dim_student (demographics, banded), dim_module_presentation (domain, B/J, length), dim_vle_site (activity_type, week_from/to), dim_assessment (type, weight, cut-off), dim_relative_day/week.
- Replaying studentVle in date order through Kafka simulates a live LMS click stream for streaming weekly risk scoring. This is defensible because OULAD only gives day-level granularity; the replay must be documented as a simulation.

### Gaps
- No peer-reviewed paper with an OULAD star schema, Kafka, or Spark benchmark was found. If the report claims novelty, phrase it as "no published design found in our search", not as an absolute.
- The ULPGC thesis content (cluster sizing, results) was not retrieved.
