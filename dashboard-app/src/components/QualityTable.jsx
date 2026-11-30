// Quality checks for the day. The gate decision itself was made by the pipeline (dbt tests);
// this tab only shows it.
import { num, pct } from "../lib/format.js";

const ICON = { good: "✓", warning: "!", critical: "✕", muted: "–" };
const HEADLINE = {
  ok: ["good", "품질 체크를 모두 통과했습니다."],
  warn: ["warning", "경고가 있는 체크가 있습니다. 숫자는 게시했지만 해석에 주의하세요."],
  block: ["critical", "검수 실패 — 이 날의 KPI는 게시하지 않았습니다."],
};

export default function QualityTable({ day }) {
  const [tone, text] = HEADLINE[day.status];
  return (
    <>
      <div className={`banner ${tone}`}><span className={`chip ${tone}`}>{ICON[tone]} {day.status === "ok" ? "정상" : day.status === "warn" ? "경고" : "차단"}</span><div>{text}</div></div>
      <div className="card">
        <table>
          <thead><tr><th>체크</th><th>값</th><th>분자 / 분모</th><th>판정</th><th className="detail">진단</th></tr></thead>
          <tbody>
            {day.dq.map((r, i) => (
              <tr key={i}>
                <td>{r.id} {r.name}</td>
                <td>{r.value == null ? "–" : pct(r.value)}</td>
                <td>{num(r.num)} / {num(r.den)}</td>
                <td><span className={`chip ${r.tone}`}>{ICON[r.tone]} {r.label}</span></td>
                <td className="detail">{r.detail || ""}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <div className="note">판정은 전체 기준이고, 진단 정보는 원인 위치를 좁히는 참고용입니다. DQ1·DQ3은 직전 7일 기준선 대비 비율.
          DQ6(집계 대사)은 게시 전 dbt 테스트로 확인되며, 실패하면 검수 실패로 게시됩니다.</div>
      </div>
      <div className="foot">
        · 주문·매출은 거래번호 기준이며, 주문 정보가 빠진 구매(평소 구매 세션의 약 4~5%) 때문에 실제보다 약 4~5% 과소 집계됩니다.<br />
        · 매출은 세금·배송비 제외, 환불 미반영(총매출, USD). 비교할 날이 없으면 "비교 불가"로 표시합니다.<br />
        · 데이터: GA4 난독화 공개 샘플(Google Merchandise Store), 운영 기간 2020-11-30 ~ 2021-01-24.
      </div>
    </>
  );
}
