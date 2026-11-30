// The whole app's state lives here: which day, which segment, which tab.
// Changing any of them re-renders the screen from the day's JSON - no page reload, no server.
import { useEffect, useState } from "react";
import { weekdayOf } from "./lib/format.js";
import KpiCards from "./components/KpiCards.jsx";
import Decomposition from "./components/Decomposition.jsx";
import TrendChart from "./components/TrendChart.jsx";
import SegmentTable from "./components/SegmentTable.jsx";
import Funnel from "./components/Funnel.jsx";
import WeeklyTable from "./components/WeeklyTable.jsx";
import QualityTable from "./components/QualityTable.jsx";

const SEGMENTS = [
  ["all", "전체"], ["desktop", "데스크톱"], ["mobile", "모바일"], ["new", "신규"], ["returning", "재방문"],
];
const STATUS = { ok: ["✓", "정상", "good"], warn: ["!", "경고", "warning"], block: ["✕", "차단", "critical"] };

// state <-> URL hash, so a view can be shared: #date=2020-12-17&seg=mobile&tab=detail
const readHash = () => Object.fromEntries(new URLSearchParams(location.hash.slice(1)));

export default function App() {
  const initial = readHash();
  const [days, setDays] = useState([]);                       // [{date, status}], newest first
  const [date, setDate] = useState(initial.date || null);
  const [segment, setSegment] = useState(initial.seg || "all");
  const [tab, setTab] = useState(initial.tab || "overview");
  const [day, setDay] = useState(null);                       // the selected day's JSON
  const [error, setError] = useState(null);

  // 1) list of published days
  useEffect(() => {
    fetch("data/days.json").then((r) => r.json()).then((list) => {
      setDays(list);
      if (!date || !list.some((d) => d.date === date)) setDate(list[0]?.date ?? null);
    }).catch(() => setError("게시된 날짜 목록을 불러오지 못했습니다."));
  }, []);

  // 2) the selected day's numbers - re-fetched whenever the date changes
  useEffect(() => {
    if (!date) return;
    setDay(null);
    fetch(`data/${date}.json`).then((r) => r.json()).then(setDay)
      .catch(() => setError(`${date} 데이터를 불러오지 못했습니다.`));
  }, [date]);

  useEffect(() => {
    if (date) history.replaceState(null, "", `#date=${date}&seg=${segment}&tab=${tab}`);
  }, [date, segment, tab]);

  const blocked = day?.status === "block";
  const activeTab = blocked && tab === "detail" ? "overview" : tab;
  const seg = day?.segments?.[segment];
  const [icon, label, tone] = STATUS[day?.status] || ["", "", "muted"];

  return (
    <>
      <header className="top">
        <h1>Merch Shop 운영 대시보드</h1>
        <label className="picker">
          <span className="sr">날짜</span>
          <select value={date || ""} onChange={(e) => setDate(e.target.value)}>
            {days.map((d) => (
              <option key={d.date} value={d.date}>
                {d.date} ({weekdayOf(d.date)}){d.status === "block" ? " · 차단" : d.status === "warn" ? " · 경고" : ""}
              </option>
            ))}
          </select>
        </label>
        {day && (
          <button className="status" onClick={() => setTab("quality")} title="데이터 품질 보기">
            <span className={`chip ${tone}`}>{icon} 데이터 {label}</span>
          </button>
        )}
      </header>

      <nav className="tabs" role="tablist">
        {[["overview", "개요"], ["detail", "퍼널 · 구분"], ["quality", "데이터 품질"]].map(([id, name]) =>
          id === "detail" && blocked ? null : (
            <button key={id} role="tab" aria-selected={activeTab === id} onClick={() => setTab(id)}>{name}</button>
          ))}
      </nav>

      <main>
        {error && <div className="banner critical">{error}</div>}
        {!day && !error && <p className="note">불러오는 중…</p>}

        {day && !blocked && activeTab !== "quality" && (
          <div className="segbar" role="group" aria-label="구분 필터">
            <span className="seglabel">구분</span>
            {SEGMENTS.map(([id, name]) => (
              <button key={id} className={segment === id ? "on" : ""} aria-pressed={segment === id} onClick={() => setSegment(id)}>{name}</button>
            ))}
          </div>
        )}

        {day && blocked && activeTab === "overview" && (
          <div className="card blocked">
            <span className="chip critical">✕ 차단</span>
            <div className="big">{day.date} 데이터 검수 실패</div>
            <p>수치를 확인 중입니다. 원인이 확인될 때까지 이 날의 매출·주문·전환 수치를 의사결정에 쓰지 마세요.</p>
            <p className="note"><button className="link" onClick={() => setTab("quality")}>데이터 품질 탭에서 자세히 보기 →</button></p>
          </div>
        )}

        {day && !blocked && activeTab === "overview" && seg && (
          <>
            {day.status === "warn" && (
              <div className="banner warning"><span className="chip warning">! 경고</span>
                <div>숫자는 게시했지만 해석에 주의가 필요합니다. <button className="link" onClick={() => setTab("quality")}>자세히</button></div>
              </div>
            )}
            <div className="section-title">어제 매출은 평소 범위 안인가 <span>· 화살표 = 최근 7일 평균 대비</span></div>
            <KpiCards seg={seg} trend={day.trend[segment] || []} weekday={day.weekday} />
            <div className="section-title">어디서 변했나 <span>· 매출 = 세션 × 주문 전환율 × 객단가</span></div>
            <div className="grid two">
              <Decomposition seg={seg} onDetail={() => setTab("detail")} />
              <TrendChart points={day.trend[segment] || []} />
            </div>
          </>
        )}

        {day && !blocked && activeTab === "detail" && seg && (
          <>
            <div className="section-title">구분별 비교 <span>· 7일 평균 대비 · 행을 누르면 그 구분으로 필터</span></div>
            <SegmentTable segments={day.segments} order={SEGMENTS} active={segment} onPick={setSegment} />
            <div className="grid two" style={{ marginTop: 12 }}>
              <Funnel seg={seg} />
              <WeeklyTable weeks={day.weekly[segment] || []} />
            </div>
          </>
        )}

        {day && activeTab === "quality" && <QualityTable day={day} />}
      </main>
    </>
  );
}
