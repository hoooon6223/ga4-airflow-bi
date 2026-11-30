// Completed weeks only (Mon-Sun ending before the selected day) - the page never shows later data.
import { money, num, pct, shortDate } from "../lib/format.js";

export default function WeeklyTable({ weeks }) {
  return (
    <div className="card">
      <h3>주간 (월~일, 끝난 주)</h3>
      {weeks.length === 0 ? <p className="note">아직 끝난 주가 없습니다.</p> : (
        <table>
          <thead><tr><th>주</th><th>세션</th><th>주문</th><th>매출</th><th>전환율</th><th>객단가</th></tr></thead>
          <tbody>
            {weeks.map((w) => (
              <tr key={w.start}>
                <td>{shortDate(w.start)}~{shortDate(w.end)}</td><td>{num(w.sessions)}</td><td>{num(w.orders)}</td>
                <td>{money(w.revenue)}</td><td>{pct(w.order_cr, 2)}</td><td>{money(w.aov)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <div className="note">주간 세션은 그 주의 서로 다른 세션 수 (일별 합계보다 약간 적음).</div>
    </div>
  );
}
