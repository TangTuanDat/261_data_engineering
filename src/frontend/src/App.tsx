import { useEffect, useState } from "react";
import type { ClassRef, Clock, Presentation } from "./api";
import { Status } from "./components/ui";
import { Alerts } from "./screens/Alerts";
import { Materials } from "./screens/Materials";
import { Outcomes } from "./screens/Outcomes";
import { Progress } from "./screens/Progress";
import { Risk } from "./screens/Risk";
import { Submissions } from "./screens/Submissions";
import { useApi } from "./useApi";

// One tab per business requirement, labelled by who uses it.
const TABS = [
  { id: "br1", label: "Alerts", user: "Tutor", Screen: Alerts },
  { id: "br2", label: "Submissions", user: "Tutor", Screen: Submissions },
  { id: "br3", label: "My progress", user: "Student", Screen: Progress },
  { id: "br4", label: "Materials", user: "Course designer", Screen: Materials },
  { id: "br5", label: "At-risk students", user: "Support team", Screen: Risk },
  { id: "br6", label: "Outcomes", user: "Management", Screen: Outcomes },
] as const;

type TabId = (typeof TABS)[number]["id"];

const DEFAULT_CLASS: ClassRef = { module: "FFF", presentation: "2014J" };

function initialTab(): TabId {
  const hash = window.location.hash.slice(1);
  return (TABS.find((t) => t.id === hash)?.id ?? "br1") as TabId;
}

export default function App() {
  const [tab, setTab] = useState<TabId>(initialTab);
  const [cls, setCls] = useState<ClassRef>(DEFAULT_CLASS);
  const presentations = useApi<Presentation[]>("/presentations");
  const clock = useApi<Clock>("/clock", 3000);

  useEffect(() => {
    window.location.hash = tab;
  }, [tab]);

  const active = TABS.find((t) => t.id === tab)!;
  const key = `${cls.module}-${cls.presentation}`;

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand">
          <strong>OULAD Learning Analytics</strong>
          <span className="muted">Open University Learning Analytics Dataset</span>
        </div>
        <label className="class-picker">
          Class{" "}
          <select
            value={key}
            onChange={(e) => {
              const [module, presentation] = e.target.value.split("-");
              setCls({ module, presentation });
            }}
          >
            {(presentations.data ?? [{ code_module: cls.module, code_presentation: cls.presentation } as Presentation]).map((p) => (
              <option key={`${p.code_module}-${p.code_presentation}`} value={`${p.code_module}-${p.code_presentation}`}>
                {p.code_module} {p.code_presentation}
                {p.domain ? ` · ${p.domain}` : ""}
              </option>
            ))}
          </select>
        </label>
        <div className="clock" title="Last simulated day closed by the streaming job">
          Simulated day <strong>{clock.data?.sim_day ?? "–"}</strong>
        </div>
      </header>

      <nav className="tabs" aria-label="Business requirements">
        {TABS.map((t) => (
          <button key={t.id} className={t.id === tab ? "tab active" : "tab"} onClick={() => setTab(t.id)}>
            <span className="tab-br">{t.id.toUpperCase()}</span> {t.label}
            <span className="tab-user">{t.user}</span>
          </button>
        ))}
      </nav>

      <main className="content">
        <Status loading={false} error={presentations.error ? `API: ${presentations.error}` : null} />
        <active.Screen key={`${tab}-${key}`} cls={cls} />
      </main>
    </div>
  );
}
