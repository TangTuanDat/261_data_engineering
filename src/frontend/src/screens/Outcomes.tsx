import { useState } from "react";
import { query, type ClassRef, type OutcomeRow } from "../api";
import { Bar, ScreenHeader, Stat, Status, pct } from "../components/ui";
import { useApi } from "../useApi";

const DIMENSIONS: Record<string, string> = {
  imd_band: "Deprivation (IMD band)",
  region: "Region",
  age_band: "Age band",
  disability: "Disability",
  highest_education: "Prior education",
  gender: "Gender",
};

/** BR6: outcome rates by student group, for all classes or the selected one. */
export function Outcomes({ cls }: { cls: ClassRef }) {
  const [dimension, setDimension] = useState("imd_band");
  const [scope, setScope] = useState<"all" | "module" | "class">("all");
  const filters =
    scope === "all" ? {} : scope === "module" ? { module: cls.module } : { module: cls.module, presentation: cls.presentation };
  const rows = useApi<OutcomeRow[]>(`/outcomes${query({ dimension, ...filters })}`);
  const timing = useApi<{ week: number; n: number }[]>(`/outcomes/withdrawal-timing${query(filters)}`);

  const data = (rows.data ?? []).filter((r) => r.grp !== "unknown");
  const imd = dimension === "imd_band" && data.length > 1 ? { low: data[0], high: data[data.length - 1] } : null;
  const maxTiming = Math.max(1, ...(timing.data ?? []).map((t) => Number(t.n)));

  return (
    <section>
      <ScreenHeader br="BR6" title="Where do students drop out?" user="Management" source="Spark SQL · gold star schema">
        Final results per student group. Compare the most and least deprived areas to find equity gaps.
      </ScreenHeader>
      <div className="toolbar">
        <label>
          Group by{" "}
          <select value={dimension} onChange={(e) => setDimension(e.target.value)}>
            {Object.entries(DIMENSIONS).map(([k, v]) => (
              <option key={k} value={k}>
                {v}
              </option>
            ))}
          </select>
        </label>
        <label>
          Scope{" "}
          <select value={scope} onChange={(e) => setScope(e.target.value as typeof scope)}>
            <option value="all">All modules</option>
            <option value="module">Module {cls.module}</option>
            <option value="class">
              Class {cls.module} {cls.presentation}
            </option>
          </select>
        </label>
      </div>

      {imd && (
        <div className="stats">
          <Stat label={`Withdrawal, most deprived (${imd.low.grp})`} value={pct(imd.low.withdrawn_rate)} tone="bad" />
          <Stat label={`Withdrawal, least deprived (${imd.high.grp})`} value={pct(imd.high.withdrawn_rate)} tone="good" />
          <Stat label="Gap" value={`${((imd.low.withdrawn_rate - imd.high.withdrawn_rate) * 100).toFixed(1)} pts`} />
        </div>
      )}

      <Status loading={rows.loading} error={rows.error} />
      {data.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>{DIMENSIONS[dimension]}</th>
              <th className="num">Students</th>
              <th>Withdrawn</th>
              <th className="num">Fail</th>
              <th className="num">Pass</th>
              <th className="num">Distinction</th>
            </tr>
          </thead>
          <tbody>
            {data.map((r) => (
              <tr key={r.grp}>
                <td>{r.grp}</td>
                <td className="num">{r.n.toLocaleString("en-US")}</td>
                <td style={{ width: "30%" }}>
                  <Bar value={r.withdrawn_rate} max={0.6} tone="bad" label={pct(r.withdrawn_rate)} />
                </td>
                <td className="num">{pct(r.fail_rate)}</td>
                <td className="num">{pct(r.pass_rate)}</td>
                <td className="num">{pct(r.distinction_rate)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <h3>When students withdraw (week of unregistration)</h3>
      <Status loading={timing.loading} error={timing.error} />
      <div className="histogram">
        {(timing.data ?? []).map((t) => (
          <div key={t.week} className="histogram-col" title={`week ${t.week}: ${t.n}`}>
            <div className="histogram-bar" style={{ height: `${(Number(t.n) / maxTiming) * 100}%` }} />
            {Number(t.week) % 5 === 0 && <span>{t.week}</span>}
          </div>
        ))}
      </div>
    </section>
  );
}
