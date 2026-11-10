export async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(`/api${path}`);
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json() as Promise<T>;
}

export function query(params: Record<string, string | number | undefined>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined) q.set(k, String(v));
  return `?${q}`;
}

export type Presentation = {
  code_module: string;
  code_presentation: string;
  year: number;
  domain: string;
  length_days: number;
};

/** The class every screen is scoped to: one module presentation. */
export type ClassRef = { module: string; presentation: string };

export type Clock = { sim_day: number | null; updated_at: string | null };

export type Alert = {
  id_student: number;
  days_inactive: number;
  clicks_7d: number;
  module_median_7d: number;
  reason: "inactive" | "low_activity" | "both";
};

/** One page of a day's alerts; `summary` covers the whole day, `total` the search matches. */
export type AlertPage = {
  sim_day: number | null;
  page: number;
  page_size: number;
  total: number;
  pages: number;
  summary: { flagged: number; inactive: number; module_median_7d: number | null };
  alerts: Alert[];
};

export type Assessment = {
  id_assessment: number;
  assessment_type: string;
  seq_in_type: number;
  deadline: number;
  deadline_imputed: boolean;
  weight: number;
};

export type StatusRow = { id_student: number; date_submitted: number | null; score: number | null };
export type AssessmentStatus = { counts: Record<string, number>; students: Record<string, StatusRow[]> };

export type ProgressRow = {
  week: number;
  clicks_week: number;
  clicks_cum: number;
  avg_score_cum: number | null;
  is_registered: boolean;
  clicks_week_p25: number | null;
  clicks_week_p50: number | null;
  clicks_week_p75: number | null;
  clicks_cum_p25: number | null;
  clicks_cum_p50: number | null;
  clicks_cum_p75: number | null;
  avg_score_cum_p50: number | null;
  bench_clicks_week_p50: number | null;
  bench_clicks_cum_p50: number | null;
  bench_avg_score_cum_p50: number | null;
  source_presentations: string | null;
};

export type Material = {
  id_site: number;
  activity_type: string;
  n_students: number;
  usage_rate: number;
  total_clicks: number;
  usage_rate_passed: number;
  usage_rate_not_passed: number;
  week_from: number | null;
  week_to: number | null;
};

export type MaterialType = {
  activity_type: string;
  n_materials: number;
  total_clicks: number;
  n_unused: number;
  avg_usage_rate: number;
};

export type Risk = { id_student: number; risk_score: number; snapshot_day: number };

export type ModelMetric = {
  week: number;
  model: string;
  auc_roc: number;
  auc_pr: number;
  recall_top10: number;
  precision_top10: number;
  precision: number | null;
  recall: number | null;
};

export type OutcomeRow = {
  grp: string;
  n: number;
  withdrawn_rate: number;
  fail_rate: number;
  pass_rate: number;
  distinction_rate: number;
};
