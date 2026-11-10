export type Series = {
  name: string;
  points: { x: number; y: number | null }[];
  color: string;
  dashed?: boolean;
  width?: number;
};

/** Optional shaded band, e.g. the class's 25th-75th percentile range. */
export type Band = { name: string; lower: { x: number; y: number | null }[]; upper: { x: number; y: number | null }[] };

const W = 640;
const H = 240;
const PAD = { left: 48, right: 12, top: 12, bottom: 28 };

/** Small dependency-free SVG line chart with a legend. Null points break the line. */
export function LineChart(props: { series: Series[]; band?: Band; xLabel: string; yLabel: string }) {
  const all = [...props.series.flatMap((s) => s.points), ...(props.band?.upper ?? [])];
  const xs = all.map((p) => p.x);
  const ys = all.flatMap((p) => (p.y === null ? [] : [Number(p.y)]));
  if (xs.length === 0 || ys.length === 0) return <p className="muted">No data to chart.</p>;

  const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
  const y1 = Math.max(...ys, 1) * 1.05;
  const sx = (x: number) => PAD.left + ((x - x0) / Math.max(1, x1 - x0)) * (W - PAD.left - PAD.right);
  const sy = (y: number) => H - PAD.bottom - (y / y1) * (H - PAD.top - PAD.bottom);

  const path = (points: { x: number; y: number | null }[]) => {
    let d = "";
    let pen = false;
    for (const p of points) {
      if (p.y === null) {
        pen = false;
        continue;
      }
      d += `${pen ? "L" : "M"}${sx(p.x).toFixed(1)},${sy(Number(p.y)).toFixed(1)}`;
      pen = true;
    }
    return d;
  };

  const band = props.band;
  const bandPath = band
    ? (() => {
        const up = band.upper.filter((p) => p.y !== null);
        const lo = band.lower.filter((p) => p.y !== null).reverse();
        if (up.length === 0) return "";
        return `M${up.map((p) => `${sx(p.x)},${sy(Number(p.y))}`).join("L")}L${lo
          .map((p) => `${sx(p.x)},${sy(Number(p.y))}`)
          .join("L")}Z`;
      })()
    : "";

  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => t * y1);
  const xTicks = Array.from(new Set([x0, ...xs.filter((x) => x % 5 === 0), x1])).sort((a, b) => a - b);

  return (
    <figure className="chart">
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`${props.yLabel} by ${props.xLabel}`}>
        {yTicks.map((t) => (
          <g key={t}>
            <line x1={PAD.left} x2={W - PAD.right} y1={sy(t)} y2={sy(t)} className="grid" />
            <text x={PAD.left - 6} y={sy(t) + 4} textAnchor="end" className="tick">
              {Math.round(t).toLocaleString("en-US")}
            </text>
          </g>
        ))}
        {xTicks.map((x) => (
          <text key={x} x={sx(x)} y={H - 8} textAnchor="middle" className="tick">
            {x}
          </text>
        ))}
        {bandPath && <path d={bandPath} className="band" />}
        {props.series.map((s) => (
          <path
            key={s.name}
            d={path(s.points)}
            fill="none"
            stroke={s.color}
            strokeWidth={s.width ?? 2}
            strokeDasharray={s.dashed ? "6 4" : undefined}
          />
        ))}
      </svg>
      <figcaption className="legend">
        {props.series.map((s) => (
          <span key={s.name}>
            <i style={{ background: s.color }} /> {s.name}
          </span>
        ))}
        {band && (
          <span>
            <i className="legend-band" /> {band.name}
          </span>
        )}
        <span className="muted">
          x: {props.xLabel} · y: {props.yLabel}
        </span>
      </figcaption>
    </figure>
  );
}
