import { useEffect, useState } from "react";
import { query, type Assessment, type AssessmentStatus, type ClassRef } from "../api";
import { Bar, ScreenHeader, Stat, Status } from "../components/ui";
import { useApi } from "../useApi";

const STATUS_LABELS: [string, string, "good" | "bad" | "neutral"][] = [
  ["on_time", "On time", "good"],
  ["late", "Late", "neutral"],
  ["missing", "Not submitted", "bad"],
  ["banked", "Banked (earlier attempt)", "neutral"],
  ["unregistered", "Unregistered before deadline", "neutral"],
];

/** BR2: submission status per assessment; the first TMA is preselected. */
export function Submissions({ cls }: { cls: ClassRef }) {
  const list = useApi<Assessment[]>(`/assessments${query({ module: cls.module, presentation: cls.presentation })}`);
  const [selected, setSelected] = useState<number | null>(null);

  useEffect(() => {
    const items = list.data ?? [];
    const firstTma = items.find((a) => a.assessment_type === "TMA" && a.seq_in_type === 1) ?? items[0];
    setSelected(firstTma ? firstTma.id_assessment : null);
  }, [list.data]);

  const status = useApi<AssessmentStatus>(selected === null ? null : `/assessments/${selected}/status`, 5000);
  const counts = status.data?.counts ?? {};
  const submitted = (counts.on_time ?? 0) + (counts.late ?? 0);
  const expected = submitted + (counts.missing ?? 0);
  const missing = status.data?.students.missing ?? [];
  const current = list.data?.find((a) => a.id_assessment === selected);

  return (
    <section>
      <ScreenHeader br="BR2" title="Who has not submitted?" user="Tutor · Module leader" source="Cassandra · submission_status_by_assessment (stream)">
        Students who unregistered before the deadline are not counted as missing, and banked results from an earlier attempt
        are not counted as submissions.
      </ScreenHeader>
      <Status loading={list.loading} error={list.error} />
      <div className="toolbar">
        <label>
          Assessment{" "}
          <select value={selected ?? ""} onChange={(e) => setSelected(Number(e.target.value))}>
            {(list.data ?? []).map((a) => (
              <option key={a.id_assessment} value={a.id_assessment}>
                {a.assessment_type} {a.seq_in_type} · due day {a.deadline}
                {a.deadline_imputed ? " (end of presentation)" : ""} · weight {a.weight}%
              </option>
            ))}
          </select>
        </label>
      </div>

      <div className="stats">
        <Stat label="Deadline (day)" value={current?.deadline ?? "–"} />
        <Stat label="Submission rate" value={expected ? `${Math.round((submitted / expected) * 100)}%` : "–"} tone="good" />
        <Stat label="Not submitted" value={counts.missing ?? 0} tone={counts.missing ? "bad" : "neutral"} />
      </div>

      <Status loading={status.loading && !status.data} error={status.error} />
      {status.data && (
        <div className="grid-2">
          <div>
            <h3>Status counts</h3>
            {STATUS_LABELS.map(([key, label, tone]) => (
              <div key={key} className="bar-row">
                <span>{label}</span>
                <Bar value={counts[key] ?? 0} max={Math.max(1, ...Object.values(counts))} tone={tone} />
              </div>
            ))}
            {Object.keys(counts).length === 0 && (
              <p className="muted">No status yet: the replay has not reached a submission or the deadline of this assessment.</p>
            )}
          </div>
          <div>
            <h3>Not submitted ({missing.length})</h3>
            {missing.length === 0 ? (
              <p className="muted">Nobody, or the deadline has not passed yet.</p>
            ) : (
              <ul className="id-list">
                {missing.map((s) => (
                  <li key={s.id_student}>{s.id_student}</li>
                ))}
              </ul>
            )}
          </div>
        </div>
      )}
    </section>
  );
}
