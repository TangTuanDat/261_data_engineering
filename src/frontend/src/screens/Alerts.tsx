import { useEffect, useState } from "react";
import { query, type Alert, type AlertPage, type ClassRef } from "../api";
import { ScreenHeader, Stat, Status, num } from "../components/ui";
import { useApi } from "../useApi";

const REASONS: Record<Alert["reason"], string> = {
  inactive: "No activity",
  low_activity: "Low activity",
  both: "No activity · low activity",
};

const PAGE_SIZE = 50;

/** BR1: the tutor's alert list; follows the replay live unless a day is pinned. Paged by the API. */
export function Alerts({ cls }: { cls: ClassRef }) {
  const [pinnedDay, setPinnedDay] = useState<string>("");
  const [search, setSearch] = useState("");
  const [student, setStudent] = useState("");
  const day = pinnedDay === "" ? undefined : Number(pinnedDay);

  // Wait for a pause in typing before asking the API.
  useEffect(() => {
    const timer = setTimeout(() => setStudent(search), 300);
    return () => clearTimeout(timer);
  }, [search]);
  // A new class, day, or search starts again from the first page, in the same render,
  // so no request goes out for the old page number.
  const filters = `${cls.module}/${cls.presentation}/${pinnedDay}/${student}`;
  const [paging, setPaging] = useState({ filters, page: 1 });
  const page = paging.filters === filters ? paging.page : 1;
  const setPage = (p: number) => setPaging({ filters, page: p });

  const alerts = useApi<AlertPage>(
    `/alerts${query({
      module: cls.module,
      presentation: cls.presentation,
      day,
      student: student || undefined,
      page,
      page_size: PAGE_SIZE,
    })}`,
    day === undefined ? 3000 : undefined,
  );
  const data = alerts.data;
  const rows = data?.alerts ?? [];
  const summary = data?.summary;
  const first = data && data.total ? (data.page - 1) * data.page_size + 1 : 0;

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
        <label>
          Student ID{" "}
          <input
            type="search"
            inputMode="numeric"
            placeholder="search"
            value={search}
            onChange={(e) => setSearch(e.target.value.replace(/\D/g, "").slice(0, 12))}
            style={{ width: 120 }}
          />
        </label>
      </div>

      <div className="stats">
        <Stat label="Simulated day" value={data?.sim_day ?? "–"} />
        <Stat label="Students flagged" value={summary?.flagged ?? 0} tone={summary?.flagged ? "bad" : "neutral"} />
        <Stat label="Inactive ≥ N days" value={summary?.inactive ?? 0} />
        <Stat label="Class median, clicks in 7 days" value={num(summary?.module_median_7d, 1)} />
      </div>

      <Status
        loading={alerts.loading && !data}
        error={alerts.error}
        empty={data !== null && rows.length === 0}
        emptyText={
          data?.sim_day === null
            ? "The replay has not started yet. Start the streaming profile to see alerts."
            : student
              ? `No flagged student ID contains ${student}.`
              : "No students flagged on this day."
        }
      />
      {rows.length > 0 && data && (
        <>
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
          <nav className="pager" aria-label="Alert pages">
            <button disabled={data.page <= 1} onClick={() => setPage(data.page - 1)}>
              ‹ Previous
            </button>
            <span className="muted">
              {first}–{first + rows.length - 1} of {data.total} · page {data.page} of {data.pages}
            </span>
            <button disabled={data.page >= data.pages} onClick={() => setPage(data.page + 1)}>
              Next ›
            </button>
          </nav>
        </>
      )}
    </section>
  );
}
