// Daily revenue (line) with the trailing 7-day average (dashed), up to the selected day only.
// Hand-drawn SVG; hovering a day shows a crosshair and a tooltip.
import { useState } from "react";
import { money, shortDate } from "../lib/format.js";

const W = 640, H = 220, L = 56, R = 16, T = 16, B = 28;

function niceStep(raw) {
  if (raw <= 0) return 1;
  const mag = 10 ** Math.floor(Math.log10(raw));
  for (const m of [1, 2, 2.5, 5, 10]) if (raw <= m * mag) return m * mag;
  return 10 * mag;
}

export default function TrendChart({ points }) {
  const [hover, setHover] = useState(null);
  if (points.length < 2) {
    return (
      <div className="card"><h3>일별 매출 (최근 4주)</h3>
        <p className="note">운영 시작일이라 아직 추이가 없습니다.</p></div>
    );
  }
  const vmax = Math.max(...points.map((p) => Math.max(p.revenue || 0, p.revenue_avg7 || 0)));
  const step = niceStep(vmax / 4), top = step * Math.ceil(vmax / step);
  const x = (i) => L + ((W - L - R) * i) / (points.length - 1);
  const y = (v) => T + (H - T - B) * (1 - v / top);
  const path = (pts) => pts.map(([a, b], i) => `${i ? "L" : "M"}${a.toFixed(1)},${b.toFixed(1)}`).join(" ");
  const rev = points.map((p, i) => [x(i), y(p.revenue)]);
  const avg = points.map((p, i) => (p.revenue_avg7 == null ? null : [x(i), y(p.revenue_avg7)])).filter(Boolean);
  const grid = Array.from({ length: Math.round(top / step) + 1 }, (_, k) => k * step);
  const last = rev[rev.length - 1];

  return (
    <div className="card">
      <h3>일별 매출 (최근 4주)</h3>
      <svg viewBox={`0 0 ${W} ${H}`} width="100%" role="img" aria-label="최근 4주 일별 매출과 7일 평균" onMouseLeave={() => setHover(null)}>
        {grid.map((g) => (
          <g key={g}>
            <line x1={L} x2={W - R} y1={y(g)} y2={y(g)} stroke="var(--grid)" />
            <text x={L - 6} y={y(g) + 4} textAnchor="end">${(g / 1000).toLocaleString()}k</text>
          </g>
        ))}
        {points.map((p, i) => ((points.length - 1 - i) % 7 === 0
          ? <text key={p.d} x={x(i)} y={H - 8} textAnchor="middle">{shortDate(p.d)}</text> : null))}
        {avg.length > 1 && <path d={path(avg)} fill="none" stroke="var(--ref)" strokeWidth="2" strokeDasharray="4 3" />}
        <path d={path(rev)} fill="none" stroke="var(--series-1)" strokeWidth="2" />
        <circle cx={last[0]} cy={last[1]} r="4" fill="var(--series-1)" stroke="var(--card)" strokeWidth="2" />
        {hover != null && <line x1={x(hover)} x2={x(hover)} y1={T} y2={H - B} stroke="var(--ink-3)" />}
        {points.map((p, i) => (
          <rect key={p.d} x={x(i) - 10} y={0} width={20} height={H - B} fill="transparent" onMouseEnter={() => setHover(i)} />
        ))}
      </svg>
      <div className="legend">
        {hover != null
          ? <span><b>{shortDate(points[hover].d)}</b> · 매출 {money(points[hover].revenue)} · 7일 평균 {money(points[hover].revenue_avg7)}</span>
          : <>
              <span><i className="sw" style={{ background: "var(--series-1)" }} />일별 매출</span>
              <span><i className="sw" style={{ background: "var(--ref)" }} />직전 7일 평균 (점선)</span>
            </>}
      </div>
    </div>
  );
}
