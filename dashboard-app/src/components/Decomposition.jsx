// Revenue = sessions x conversion rate x AOV, so ln(revenue change) = sum of the three ln changes.
// That splits "how much did each factor move" exactly, versus the 7-day average.
import { delta, signedPct, direction } from "../lib/format.js";

export default function Decomposition({ seg, onDetail }) {
  const factors = [
    ["세션", seg.sessions, seg.sessions_avg7],
    ["주문 전환율", seg.order_cr, seg.order_cr_avg7],
    ["객단가", seg.aov, seg.aov_avg7],
  ].map(([label, cur, base]) => ({ label, change: delta(cur, base) }));

  const ok = seg.revenue_avg7 != null && factors.every((f) => f.change != null);
  const scale = ok ? Math.max(0.05, ...factors.map((f) => Math.abs(f.change))) : 1;
  const top = ok ? factors.reduce((a, b) => (Math.abs(Math.log1p(b.change)) > Math.abs(Math.log1p(a.change)) ? b : a)) : null;

  return (
    <div className="card">
      <h3>매출 분해 (7일 평균 대비)</h3>
      {ok ? (
        <>
          {factors.map((f) => (
            <div className="factor" key={f.label}>
              <span>{f.label}</span>
              <div className="track" title={signedPct(f.change)}>
                <div className="mid" />
                <div className={`fill ${f.change >= 0 ? "pos" : "neg"}`}
                  style={{ [f.change >= 0 ? "left" : "right"]: "50%", width: `${((Math.abs(f.change) / scale) * 50).toFixed(1)}%` }} />
              </div>
              <b className={direction(f.change)} style={{ textAlign: "right" }}>{signedPct(f.change)}</b>
            </div>
          ))}
          <div className="legend">
            <span><i className="sw" style={{ background: "var(--series-1)" }} />평균보다 높음</span>
            <span><i className="sw" style={{ background: "var(--series-2)" }} />낮음</span>
          </div>
          <div className="note">7일 평균 대비 가장 크게 움직인 항: {top.label} ({signedPct(top.change)})</div>
        </>
      ) : (
        <p className="note">7일 평균 비교 불가 (기준이 되는 유효한 날이 5일 미만)</p>
      )}
      <div className="note"><button className="link" onClick={onDetail}>퍼널·구분별로 보기 →</button></div>
    </div>
  );
}
