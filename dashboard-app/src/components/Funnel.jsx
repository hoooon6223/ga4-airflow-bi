// Funnel by reach: did the session reach each step at all. The checkout bar is split into
// "via cart" and "direct", because about a quarter of checkouts skip the cart.
import { num, pct } from "../lib/format.js";

export default function Funnel({ seg }) {
  const top = seg.sessions;
  const steps = [
    { label: "세션", n: seg.sessions, rate: null },
    { label: "상품 조회", n: seg.view_sessions, rate: seg.view_rate },
    { label: "결제 시작", n: seg.checkout_sessions, rate: seg.view_to_checkout, split: [seg.checkout_with_cart, seg.checkout_direct] },
    { label: "구매 세션", n: seg.purchase_sessions, rate: seg.checkout_to_purchase },
  ];
  const w = (v) => `${((v / top) * 100).toFixed(2)}%`;
  return (
    <div className="card funnel">
      <h3>퍼널 <span className="note">(세션이 각 단계에 도달했는지 · 괄호는 앞 단계 대비)</span></h3>
      {steps.map((s) => (
        <div className="row" key={s.label}>
          <span>{s.label}</span>
          <div className="bar">
            {s.split ? (
              <>
                <div className="seg first" style={{ width: w(s.split[0]) }} title={`장바구니 담고 결제 ${num(s.split[0])}`} />
                <div className="seg direct" style={{ width: w(s.split[1]) }} title={`바로 결제 ${num(s.split[1])}`} />
              </>
            ) : <div className="seg" style={{ width: w(s.n) }} />}
          </div>
          <span className="n">{num(s.n)}{s.rate != null && ` (${pct(s.rate)})`}</span>
        </div>
      ))}
      <div className="legend">
        <span><i className="sw" style={{ background: "var(--series-1)" }} />장바구니 담고 결제</span>
        <span><i className="sw" style={{ background: "var(--series-2)" }} />바로 결제 {pct(seg.direct_checkout_share)}</span>
        <span>장바구니 담기율 {pct(seg.cart_rate)}</span>
      </div>
      <div className="note">구매 세션 {num(seg.purchase_sessions)} &lt; 주문 {num(seg.orders)}: 한 세션에서 여러 건을 주문할 수 있습니다.</div>
    </div>
  );
}
