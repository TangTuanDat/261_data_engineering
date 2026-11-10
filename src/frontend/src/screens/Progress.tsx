import { useEffect, useState } from "react";
import { query, type ClassRef, type ProgressRow } from "../api";
import { LineChart } from "../components/LineChart";
import { ScreenHeader, Stat, Status, num } from "../components/ui";
import { useApi } from "../useApi";

/** BR3: one student's weekly clicks and scores against the class and the passing group. */
export function Progress({ cls }: { cls: ClassRef }) {
  const ids = useApi<number[]>(`/students${query({ module: cls.module, presentation: cls.presentation, limit: 200 })}`);
  const [student, setStudent] = useState<number | null>(null);
  const [week, setWeek] = useState(4);
  const [metric, setMetric] = useState<"weekly" | "cumulative">("cumulative");

  useEffect(() => setStudent(ids.data?.[0] ?? null), [ids.data]);

  const rows = useApi<ProgressRow[]>(
    student === null ? null : `/students/${student}/progress${query({ module: cls.module, presentation: cls.presentation })}`,
  );
  const data = rows.data ?? [];
  const at = data.find((r) => r.week === week);
  const cum = metric === "cumulative";

  return (
    <section>
      <ScreenHeader br="BR3" title="How am I doing compared with my class?" user="Student" source="Spark SQL · gold.mart_cohort_weekly, mart_success_benchmark">
        Your clicks each week against the middle half of your class (shaded) and against students who passed earlier
        presentations of this module.
      </ScreenHeader>
      <div className="toolbar">
        <label>
          Student{" "}
          <select value={student ?? ""} onChange={(e) => setStudent(Number(e.target.value))}>
            {(ids.data ?? []).map((id) => (
              <option key={id}>{id}</option>
            ))}
          </select>
        </label>
        <label>
          Week <input type="number" value={week} min={0} max={38} onChange={(e) => setWeek(Number(e.target.value))} style={{ width: 70 }} />
        </label>
        <label>
          <select value={metric} onChange={(e) => setMetric(e.target.value as "weekly" | "cumulative")}>
            <option value="cumulative">Clicks so far</option>
            <option value="weekly">Clicks per week</option>
          </select>
        </label>
      </div>
      <Status loading={rows.loading || ids.loading} error={rows.error ?? ids.error} />
      {at && (
        <div className="stats">
          <Stat label={`My clicks so far (week ${week})`} value={num(at.clicks_cum)} />
          <Stat label="Class median" value={num(at.clicks_cum_p50)} />
          <Stat label="Passing-group median" value={at.bench_clicks_cum_p50 === null ? "no earlier data" : num(at.bench_clicks_cum_p50)} />
          <Stat
            label="Where I stand"
            value={
              at.clicks_cum_p25 === null
                ? "–"
                : at.clicks_cum < Number(at.clicks_cum_p25)
                  ? "Bottom quarter"
                  : at.clicks_cum > Number(at.clicks_cum_p75)
                    ? "Top quarter"
                    : "Middle half"
            }
            tone={at.clicks_cum_p25 !== null && at.clicks_cum < Number(at.clicks_cum_p25) ? "bad" : "good"}
          />
          <Stat label="My average score" value={num(at.avg_score_cum, 1)} />
          <Stat label="Class median score" value={num(at.avg_score_cum_p50, 1)} />
        </div>
      )}
      {data.length > 0 && (
        <LineChart
          xLabel="week"
          yLabel={cum ? "clicks so far" : "clicks per week"}
          band={{
            name: "class 25th–75th percentile",
            lower: data.map((r) => ({ x: r.week, y: cum ? r.clicks_cum_p25 : r.clicks_week_p25 })),
            upper: data.map((r) => ({ x: r.week, y: cum ? r.clicks_cum_p75 : r.clicks_week_p75 })),
          }}
          series={[
            { name: "Me", color: "var(--accent)", width: 3, points: data.map((r) => ({ x: r.week, y: cum ? r.clicks_cum : r.clicks_week })) },
            { name: "Class median", color: "var(--muted)", points: data.map((r) => ({ x: r.week, y: cum ? r.clicks_cum_p50 : r.clicks_week_p50 })) },
            {
              name: `Passed earlier (${data[0].source_presentations ?? "none"})`,
              color: "var(--good)",
              dashed: true,
              points: data.map((r) => ({ x: r.week, y: cum ? r.bench_clicks_cum_p50 : r.bench_clicks_week_p50 })),
            },
          ]}
        />
      )}
    </section>
  );
}
