// Five stat cards: big value -> one headline comparison (vs 7-day average, with arrow)
// -> the reference values -> a 14-day sparkline. Same rules as the Python template.
import { money, num, pct, delta, deltaPp, direction, ARROW } from "../lib/format.js";

const CARDS = [
  { key: "revenue", label: "매출", fmt: money, hero: true },
  { key: "orders", label: "주문", fmt: num },
  { key: "sessions", label: "세션", fmt: num },
  { key: "order_cr", label: "주문 전환율", fmt: (v) => pct(v, 2), rate: true },
  { key: "aov", label: "객단가", fmt: money },
];

function compare(cur, base, rate) {
  if (rate) {
    const d = deltaPp(cur, base);
    return { dir: direction(d, 0.05), text: d == null ? null : Math.abs(d).toFixed(2) + "%p" };
  }
  const d = delta(cur, base);
  return { dir: direction(d), text: d == null ? null : (Math.abs(d) * 100).toFixed(1) + "%" };
}

function Sparkline({ values }) {
  const v = values.filter((x) => x != null);
  if (v.length < 2) return null;
  const W = 120, H = 30, P = 3, lo = Math.min(...v), hi = Math.max(...v), span = hi - lo || 1;
  const d = v.map((x, i) => `${i ? "L" : "M"}${(P + ((W - 2 * P) * i) / (v.length - 1)).toFixed(1)},${(P + (H - 2 * P) * (1 - (x - lo) / span)).toFixed(1)}`).join(" ");
  return (
    <svg className="spark" viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" role="img" aria-label="최근 14일 추이">
      <path d={d} vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

export default function KpiCards({ seg, trend, weekday }) {
  const recent = trend.slice(-14);
  return (
    <>
      <div className="grid tiles">
        {CARDS.map((c) => {
          const cur = seg[c.key], avg = seg[`${c.key}_avg7`], wow = seg[`${c.key}_wow`];
          const a = compare(cur, avg, c.rate), w = compare(cur, wow, c.rate);
          return (
            <div key={c.key} className={`card tile${c.hero ? " hero" : ""}`}>
              <div className="label">{c.label}</div>
              <div className="value">{c.fmt(cur)}</div>
              {a.text ? (
                <>
                  <div className={`head ${a.dir}`}>{ARROW[a.dir]} {a.text}<small>7일 평균 대비</small></div>
                  <div className="ref">7일 평균 <b>{c.fmt(avg)}</b></div>
                </>
              ) : (
                <div className="head na">비교 불가<small>7일 평균 기준 부족</small></div>
              )}
              <div className="ref">
                {w.text ? (<>지난주 {weekday} <b>{c.fmt(wow)}</b> <span className={w.dir}>{ARROW[w.dir]} {w.text}</span></>)
                  : `지난주 ${weekday} 비교 불가`}
              </div>
              <Sparkline values={recent.map((p) => p[c.key])} />
            </div>
          );
        })}
      </div>
      {recent.length >= 2 && <div className="note">카드 아래 선은 최근 14일 추이이고, 오른쪽 끝이 오늘입니다.</div>}
    </>
  );
}
