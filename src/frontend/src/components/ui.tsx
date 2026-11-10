import type { ReactNode } from "react";

export const pct = (x: number | null | undefined, digits = 1) =>
  x === null || x === undefined ? "–" : `${(Number(x) * 100).toFixed(digits)}%`;

export const num = (x: number | null | undefined, digits = 0) =>
  x === null || x === undefined ? "–" : Number(x).toLocaleString("en-US", { maximumFractionDigits: digits });

/** Header of a screen: the business requirement, who it serves, and where the data comes from. */
export function ScreenHeader(props: { br: string; title: string; user: string; source: string; children?: ReactNode }) {
  return (
    <header className="screen-header">
      <div className="screen-tags">
        <span className="tag tag-br">{props.br}</span>
        <span className="tag">{props.user}</span>
        <span className="tag tag-source">{props.source}</span>
      </div>
      <h2>{props.title}</h2>
      {props.children && <p className="muted">{props.children}</p>}
    </header>
  );
}

export function Status(props: { loading: boolean; error: string | null; empty?: boolean; emptyText?: string }) {
  if (props.loading) return <p className="muted">Loading…</p>;
  if (props.error) return <p className="error">Could not load data: {props.error}</p>;
  if (props.empty) return <p className="muted">{props.emptyText ?? "No data."}</p>;
  return null;
}

export function Stat(props: { label: string; value: ReactNode; tone?: "bad" | "good" | "neutral" }) {
  return (
    <div className={`stat stat-${props.tone ?? "neutral"}`}>
      <div className="stat-value">{props.value}</div>
      <div className="stat-label">{props.label}</div>
    </div>
  );
}

/** Horizontal bar with the value written next to it; `max` sets the full width. */
export function Bar(props: { value: number; max: number; tone?: "bad" | "good" | "neutral"; label?: string }) {
  const width = props.max > 0 ? Math.min(100, (props.value / props.max) * 100) : 0;
  return (
    <div className="bar">
      <div className={`bar-fill bar-${props.tone ?? "neutral"}`} style={{ width: `${width}%` }} />
      <span className="bar-label">{props.label ?? num(props.value)}</span>
    </div>
  );
}
