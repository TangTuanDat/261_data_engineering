import { query, type ClassRef, type Material, type MaterialType } from "../api";
import { Bar, ScreenHeader, Status, num, pct } from "../components/ui";
import { useApi } from "../useApi";

/** BR4: the least-used materials of a class, and usage by activity type. */
export function Materials({ cls }: { cls: ClassRef }) {
  const q = query({ module: cls.module, presentation: cls.presentation });
  const least = useApi<Material[]>(`/materials/least-used${q}&limit=5`);
  const byType = useApi<MaterialType[]>(`/materials/by-type${q}`);
  const gap = useApi<(Material & { usage_rate_gap: number })[]>(`/materials/success-gap${q}&limit=5`);
  const maxClicks = Math.max(1, ...(byType.data ?? []).map((t) => Number(t.total_clicks)));

  return (
    <section>
      <ScreenHeader br="BR4" title="Which materials are ignored?" user="Course designer" source="Spark SQL · gold.mart_material_summary">
        Usage counts only clicks made while the student was registered. Planned weeks exist for few materials, so the
        planned-vs-actual comparison only covers those.
      </ScreenHeader>

      <h3>Five least-used materials</h3>
      <Status loading={least.loading} error={least.error} />
      {least.data && (
        <table>
          <thead>
            <tr>
              <th>Material</th>
              <th>Type</th>
              <th className="num">Students who opened it</th>
              <th className="num">Share of class</th>
              <th className="num">Clicks</th>
              <th>Planned weeks</th>
            </tr>
          </thead>
          <tbody>
            {least.data.map((m) => (
              <tr key={m.id_site}>
                <td>{m.id_site}</td>
                <td>{m.activity_type}</td>
                <td className="num">{num(m.n_students)}</td>
                <td className="num">{pct(m.usage_rate)}</td>
                <td className="num">{num(m.total_clicks)}</td>
                <td>{m.week_from === null ? "not planned" : `${m.week_from}–${m.week_to}`}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <div className="grid-2">
        <div>
          <h3>Clicks by activity type</h3>
          <Status loading={byType.loading} error={byType.error} />
          {(byType.data ?? []).map((t) => (
            <div key={t.activity_type} className="bar-row">
              <span>
                {t.activity_type} <span className="muted">({t.n_materials}, {t.n_unused} unused)</span>
              </span>
              <Bar value={Number(t.total_clicks)} max={maxClicks} />
            </div>
          ))}
        </div>
        <div>
          <h3>Used more by students who passed</h3>
          <Status loading={gap.loading} error={gap.error} />
          {gap.data && (
            <table>
              <thead>
                <tr>
                  <th>Material</th>
                  <th className="num">Passed</th>
                  <th className="num">Did not pass</th>
                </tr>
              </thead>
              <tbody>
                {gap.data.map((m) => (
                  <tr key={m.id_site}>
                    <td>
                      {m.id_site} <span className="muted">{m.activity_type}</span>
                    </td>
                    <td className="num">{pct(m.usage_rate_passed)}</td>
                    <td className="num">{pct(m.usage_rate_not_passed)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </section>
  );
}
