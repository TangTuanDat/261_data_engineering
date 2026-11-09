import { useState } from "react";
import { query, type ClassRef, type ModelMetric, type Risk as RiskRow } from "../api";
import { Bar, ScreenHeader, Status, num } from "../components/ui";
import { useApi } from "../useApi";

/** BR5: highest-risk students of a class at a snapshot week, plus how good the model is. */
export function Risk({ cls }: { cls: ClassRef }) {
  const [week, setWeek] = useState(4);
  const scores = useApi<RiskRow[]>(`/risk${query({ module: cls.module, presentation: cls.presentation, week, limit: 20 })}`);
  const metrics = useApi<ModelMetric[]>("/model-metrics");
  const forWeek = (metrics.data ?? []).filter((m) => m.week === week);
  const isTrainingYear = cls.presentation.startsWith("2013");

  return (
    <section>
      <ScreenHeader br="BR5" title="Students most at risk" user="Student support team" source="Cassandra · risk_by_module (batch)">
        Probability of failing or withdrawing, from data up to the end of the chosen week only. The model is trained on
        2013 presentations and scores the 2014 ones.
      </ScreenHeader>
      <div className="toolbar">
        <label>
          Week{" "}
          <select value={week} onChange={(e) => setWeek(Number(e.target.value))}>
            {Array.from({ length: 13 }, (_, w) => (
              <option key={w}>{w}</option>
            ))}
          </select>
        </label>
      </div>

      <div className="grid-2">
        <div>
          <h3>Top 20 by risk</h3>
          <Status
            loading={scores.loading}
            error={scores.error}
            empty={scores.data?.length === 0}
            emptyText={isTrainingYear ? "2013 presentations are the training set; pick a 2014 class." : "No scores for this week."}
          />
          {scores.data && scores.data.length > 0 && (
            <table>
              <thead>
                <tr>
                  <th>Student</th>
                  <th>Risk</th>
                </tr>
              </thead>
              <tbody>
                {scores.data.map((r) => (
                  <tr key={r.id_student}>
                    <td>{r.id_student}</td>
                    <td style={{ width: "70%" }}>
                      <Bar value={r.risk_score} max={1} tone={r.risk_score >= 0.5 ? "bad" : "neutral"} label={`${Math.round(r.risk_score * 100)}%`} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
        <div>
          <h3>Model quality at week {week}</h3>
          <Status
            loading={metrics.loading}
            error={metrics.error}
            empty={metrics.data !== null && forWeek.length === 0}
            emptyText="Metrics are computed for weeks 1, 2, 4 and 8."
          />
          {forWeek.length > 0 && (
            <table>
              <thead>
                <tr>
                  <th>Model</th>
                  <th className="num">AUC-ROC</th>
                  <th className="num">AUC-PR</th>
                  <th className="num">Recall in top 10%</th>
                </tr>
              </thead>
              <tbody>
                {forWeek.map((m) => (
                  <tr key={m.model}>
                    <td>{m.model === "baseline-clicks" ? "Baseline: fewest clicks" : "Logistic regression"}</td>
                    <td className="num">{num(m.auc_roc, 3)}</td>
                    <td className="num">{num(m.auc_pr, 3)}</td>
                    <td className="num">{num(m.recall_top10, 3)}</td>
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
