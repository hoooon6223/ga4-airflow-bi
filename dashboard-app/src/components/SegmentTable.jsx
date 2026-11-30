// All five segments side by side. Clicking a row sets the segment filter for the whole app.
import { money, num, pct, delta, signedPct, direction } from "../lib/format.js";

export default function SegmentTable({ segments, order, active, onPick }) {
  return (
    <div className="card">
      <table>
        <thead>
          <tr><th>구분</th><th>세션</th><th>주문</th><th>전환율</th><th>전환율 vs 7일</th><th>매출</th><th>매출 vs 7일</th></tr>
        </thead>
        <tbody>
          {order.map(([id, name]) => {
            const s = segments[id];
            if (!s) return null;
            const revD = delta(s.revenue, s.revenue_avg7);
            const crPp = s.order_cr_avg7 == null ? null : Math.round((s.order_cr - s.order_cr_avg7) * 10000) / 100 + 0; // +0 avoids "-0.00"
            return (
              <tr key={id} className={`pick${active === id ? " on" : ""}`} onClick={() => onPick(id)}>
                <td>{name}</td><td>{num(s.sessions)}</td><td>{num(s.orders)}</td><td>{pct(s.order_cr, 2)}</td>
                <td>{crPp == null ? "–" : (crPp >= 0 ? "+" : "") + crPp.toFixed(2) + "%p"}</td>
                <td>{money(s.revenue)}</td>
                <td className={direction(revD)}>{signedPct(revD) ?? "–"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <div className="note">신규 = 이 브라우저의 첫 세션, 재방문 = 30분 이상 쉬었다가 같은 브라우저로 다시 온 세션 (재구매와 다름).
        신규가 몰리면 사이트에 문제가 없어도 전체 전환율이 내려갑니다.</div>
    </div>
  );
}
