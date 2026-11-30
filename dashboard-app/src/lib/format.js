// Number formatting and comparisons, shared by every component.

export const money = (v) => (v == null ? "–" : "$" + Math.round(v).toLocaleString("en-US"));
export const num = (v) => (v == null ? "–" : Math.round(v).toLocaleString("en-US"));
export const pct = (v, digits = 1) => (v == null ? "–" : (v * 100).toFixed(digits) + "%");

// relative change (cur vs base); null = "비교 불가"
export const delta = (cur, base) => (cur == null || base == null || base === 0 ? null : cur / base - 1);
// change in percentage points, for rates such as the conversion rate
export const deltaPp = (cur, base) => (cur == null || base == null ? null : (cur - base) * 100);

export const signedPct = (v) => (v == null ? null : (v > 0 ? "+" : "") + (v * 100).toFixed(1) + "%");

// up / down / flat for coloring; eps is the "no real change" band
export const direction = (v, eps = 0.005) => (v == null ? "na" : v > eps ? "up" : v < -eps ? "down" : "flat");
export const ARROW = { up: "▲", down: "▼", flat: "≈", na: "" };

export const WEEKDAY = "월화수목금토일";
export const weekdayOf = (iso) => WEEKDAY[(new Date(iso + "T00:00:00").getDay() + 6) % 7];
export const shortDate = (iso) => `${Number(iso.slice(5, 7))}/${Number(iso.slice(8, 10))}`;
