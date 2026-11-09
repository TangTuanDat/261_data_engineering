import { useState } from "react";
import { query, type Alert, type ClassRef } from "../api";
import { ScreenHeader, Stat, Status, num } from "../components/ui";
import { useApi } from "../useApi";

const REASONS: Record<Alert["reason"], string> = {
  inactive: "No activity",
  low_activity: "Low activity",
  both: "No activity · low activity",
};

/** BR1: the tutor's alert list; follows the replay live unless a day is pinned. */
export function Alerts({ cls }: { cls: ClassRef }) {
  const [pinnedDay, setPinnedDay] = useState<string>("");
  const day = pinnedDay === "" ? undefined : Number(pinnedDay);
  const alerts = useApi<{ sim_day: number | null; alerts: Alert[] }>(
    `/alerts${query({ module: cls.module, presentation: cls.presentation, day })}`,
    day === undefined ? 3000 : undefined,
  );
  const rows = alerts.data?.alerts ?? [];
  const inactive = rows.filter((a) => a.reason !== "low_activity").length;

  return (
    <section>
      <ScreenHeader br="BR1" title="Students to contact today" user="Tutor" source="Cassandra · alerts_by_module (stream)">
        Students still registered who have not used the VLE for many days, or whose clicks in the last 7 days are far below
        the class median. The list updates by itself as the simulated days are replayed.
      </ScreenHeader>

      <div className="toolbar">
        <label>
          Simulated day{" "}
          <input
            type="number"
            placeholder="latest"
            value={pinnedDay}
            onChange={(e) => setPinnedDay(e.target.value)}
            style={{ width: 90 }}
          />
        </label>
        {day === undefined && <span className="live-dot">live</span>}
      </div>

      <div className="stats">
        <Stat label="Simulated day" value={alerts.data?.sim_day ?? "–"} />
        <Stat label="Students flagged" value={rows.length} tone={rows.length ? "bad" : "neutral"} />
        <Stat label="Inactive ≥ N days" value={inactive} />
        <Stat label="Class median, clicks in 7 days" value={num(rows[0]?.module_median_7d, 1)} />
      </div>

      <Status
        loading={alerts.loading && !alerts.data}
        error={alerts.error}
        empty={alerts.data !== null && rows.length === 0}
        emptyText={
          alerts.data?.sim_day === null
            ? "The replay has not started yet. Start the streaming profile to see alerts."
            : "No students flagged on this day."
        }
      />
      {rows.length > 0 && (
        <table>
          <thead>
            <tr>
              <th>Student</th>
              <th>Reason</th>
              <th className="num">Days without activity</th>
              <th className="num">Clicks, last 7 days</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((a) => (
              <tr key={a.id_student}>
                <td>{a.id_student}</td>
                <td>
                  <span className={`pill pill-${a.reason}`}>{REASONS[a.reason]}</span>
                </td>
                <td className="num">{a.days_inactive}</td>
                <td className="num">{a.clicks_7d}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  );
}
