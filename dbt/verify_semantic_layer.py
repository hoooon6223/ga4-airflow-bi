"""시멘틱 레이어(MetricFlow) 검증: mf query 결과가 kpi_daily, 그리고 설계 때 정한 기준 숫자와 같은지 대조한다.

    cd dbt && GCP_KEYFILE=~/.gcp/<key>.json ../.venv/bin/python verify_semantic_layer.py [--target test]

1) 날짜 × 구분(전체·기기·신규/재방문)마다 K01~K07, F10~F12가 kpi_daily와 같은가 (건수는 정확히, 금액·비율은 반올림 오차만)
2) 기간 합계가 f_orders(주문 원장)를 직접 합한 값과 같은가 - f_sessions를 거치지 않는 독립 경로
3) 기간 합계가 docs/03의 기준 숫자와 같은가 (백필 11/30~1/10, 운영 기간 56일)
하나라도 어긋나면 종료 코드 1.
"""
import argparse
import csv
import os
import subprocess
import sys
import tempfile

from google.cloud import bigquery

PROJECT = "bigquery-457902"
BASELINES = {  # (시작, 끝): (주문, 매출 반올림, 세션) - README §8
    ("2020-11-30", "2021-01-10"): (2642, 182560, 175174),
    ("2020-11-30", "2021-01-24"): (3232, 221762, 230471),
}
SEGMENTS = {  # kpi_daily segment_type -> mf group-by
    "all": None,
    "device": "session_day__device_group",
    "visitor": "session_day__visitor_type",
}
METRICS = ["revenue", "orders", "sessions", "order_conversion_rate", "aov",
           "purchase_session_conversion_rate", "orders_per_purchase_session",
           "view_rate", "view_to_checkout", "checkout_to_purchase"]


def mf_query(group_by, target):
    with tempfile.NamedTemporaryFile(suffix=".csv") as f:
        cols = ",".join(["metric_time__day"] + ([group_by] if group_by else []))
        subprocess.run([os.path.join(os.path.dirname(sys.executable), "mf"), "query", "--metrics", ",".join(METRICS),
                        "--group-by", cols, "--csv", f.name, "--quiet"],
                       check=True, env={**os.environ, "DBT_PROFILES_DIR": ".", "DBT_TARGET": target})
        with open(f.name) as fh:
            return list(csv.DictReader(fh))


def close(a, b, tol):
    if a is None or b is None or a == "":
        return (a in (None, "")) and b is None
    return abs(float(a) - float(b)) <= tol


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", default="prod", choices=["prod", "test"])
    target = ap.parse_args().target
    dataset = "ga4_mart" if target == "prod" else "ga4_mart_test"
    # mf reads target/semantic_manifest.json, not the YAML: re-parse so edits to the YAML are what gets checked.
    subprocess.run([os.path.join(os.path.dirname(sys.executable), "dbt"), "parse", "--profiles-dir", ".",
                    "--target", target, "-q"], check=True)
    bq = bigquery.Client.from_service_account_json(os.environ["GCP_KEYFILE"], project=PROJECT)

    kpi = {}
    for r in bq.query(f"""select cast(kpi_date as string) d, segment_type t, segment_value v, sessions, orders, revenue,
                                 view_sessions, checkout_sessions, purchase_sessions,
                                 view_rate, view_to_checkout, checkout_to_purchase
                          from `{PROJECT}.{dataset}.kpi_daily`
                          where kpi_date between '2020-11-30' and '2021-01-24'""").result():
        kpi[(r.d, r.t, r.v)] = r
    days = sorted({k[0] for k in kpi})
    print(f"kpi_daily: {len(days)}일 ({days[0]} ~ {days[-1]}), {len(kpi)}행")

    errors, checked = [], 0
    for seg_type, group_by in SEGMENTS.items():
        for row in mf_query(group_by, target):
            d = row["metric_time__day"][:10]
            if d not in days:
                continue
            key = (d, seg_type, row[group_by] if group_by else "all")
            k = kpi.pop(key, None)
            if k is None:
                errors.append(f"{key}: mf에만 있음")
                continue
            cr = k.orders / k.sessions if k.sessions else None
            aov = k.revenue / k.orders if k.orders else None
            ps_cr = k.purchase_sessions / k.sessions if k.sessions else None
            opps = k.orders / k.purchase_sessions if k.purchase_sessions else None
            for name, mv, kv, tol in [("sessions", row["sessions"], k.sessions, 0), ("orders", row["orders"], k.orders, 0),
                                      ("revenue", row["revenue"], k.revenue, 0.005),
                                      ("order_conversion_rate", row["order_conversion_rate"], cr, 1e-9),
                                      ("aov", row["aov"], aov, 1e-6),
                                      ("purchase_session_conversion_rate", row["purchase_session_conversion_rate"], ps_cr, 1e-9),
                                      ("orders_per_purchase_session", row["orders_per_purchase_session"], opps, 1e-9),
                                      ("view_rate", row["view_rate"], k.view_rate, 1e-9),
                                      ("view_to_checkout", row["view_to_checkout"], k.view_to_checkout, 1e-9),
                                      ("checkout_to_purchase", row["checkout_to_purchase"], k.checkout_to_purchase, 1e-9)]:
                checked += 1
                if not close(mv, kv, tol):
                    errors.append(f"{key} {name}: mf={mv} kpi_daily={kv}")
    errors += [f"{key}: kpi_daily에만 있음" for key in kpi]
    print(f"1) 날짜 × 구분 대조: 값 {checked}개, 불일치 {len(errors)}개")

    # 2) 기간 합계: mf 전체 vs f_orders 직접 합
    all_rows = [r for r in mf_query(None, target) if r["metric_time__day"][:10] in days]
    mf_tot = (sum(int(r["orders"]) for r in all_rows), sum(float(r["revenue"]) for r in all_rows),
              sum(int(r["sessions"]) for r in all_rows))
    fo = list(bq.query(f"""select count(*) n, sum(purchase_revenue) rev from `{PROJECT}.{dataset}.f_orders`
                           where order_date between '{days[0]}' and '{days[-1]}'""").result())[0]
    ok2 = mf_tot[0] == fo.n and abs(mf_tot[1] - fo.rev) < 0.01
    print(f"2) mf 합계 주문 {mf_tot[0]:,} · 매출 ${mf_tot[1]:,.2f} · 세션 {mf_tot[2]:,} "
          f"vs f_orders 주문 {fo.n:,} · 매출 ${fo.rev:,.2f} → {'일치' if ok2 else '불일치'}")
    if not ok2:
        errors.append("mf 합계 ≠ f_orders 합계")

    # 3) 기준 숫자 (데이터가 그 구간을 다 덮을 때만)
    for (s, e), (o, rev, ses) in BASELINES.items():
        part = [r for r in all_rows if s <= r["metric_time__day"][:10] <= e]
        if len({r["metric_time__day"][:10] for r in part}) < len([d for d in days if s <= d <= e]) or days[-1] < e:
            print(f"3) 기준 {s}~{e}: 아직 데이터가 다 차지 않아 건너뜀")
            continue
        got = (sum(int(r["orders"]) for r in part), round(sum(float(r["revenue"]) for r in part)),
               sum(int(r["sessions"]) for r in part))
        ok3 = got == (o, rev, ses)
        print(f"3) 기준 {s}~{e}: mf {got} vs 기준 {(o, rev, ses)} → {'일치' if ok3 else '불일치'}")
        if not ok3:
            errors.append(f"기준 {s}~{e} 불일치")

    for e in errors[:20]:
        print("  ✗", e)
    print("결과:", "통과" if not errors else f"실패 ({len(errors)}건)")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
