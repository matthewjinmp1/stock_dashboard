// Numbers and dates as short text. Missing values are "--".

export const MISSING = "--";
const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export const isNumber = value => typeof value === "number" && Number.isFinite(value);

const ESCAPES = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
export const esc = value => String(value ?? "").replace(/[&<>"']/g, char => ESCAPES[char]);

/** Three significant figures without trailing zeros: 148, 30.8, 5.06. */
export function short(value) {
  if (!isNumber(value)) return MISSING;
  const size = Math.abs(value);
  const text = value.toFixed(size >= 100 ? 0 : size >= 10 ? 1 : 2);
  return (text.includes(".") ? text.replace(/\.?0+$/, "") : text).replace(/^-0$/, "0");
}

export function money(value) {
  if (!isNumber(value)) return MISSING;
  for (const [size, suffix] of [[1e12, "T"], [1e9, "B"], [1e6, "M"]]) {
    if (Math.abs(value) >= size) return short(value / size) + suffix;
  }
  return short(value);
}

export const percent = value => (isNumber(value) ? `${short(value * 100)}%` : MISSING);

/** One decimal, so the figures in a table line up. */
export const percent1 = value => (isNumber(value) ? `${(value * 100).toFixed(1).replace(/^-0\.0$/, "0.0")}%` : MISSING);

export const signed = (value, format) => (isNumber(value) && value > 0 ? "+" : "") + format(value);

const BY_KIND = { money, shares: money, percent, ratio: short, number: short, price: short, per_share: short };
export const byKind = (value, kind) => (BY_KIND[kind] || short)(value);

/** "2026-09-30" as a local date, or null. */
export function parseDate(text) {
  const match = String(text || "").match(/^(\d{4})-(\d{2})-(\d{2})/);
  return match ? new Date(+match[1], match[2] - 1, +match[3]) : null;
}

export const longDate = date => (date ? `${MONTHS[date.getMonth()]} ${date.getDate()}, ${date.getFullYear()}` : MISSING);

/** A statement column's heading: "Sep 2026", or TTM and MRQ as they are. */
export function periodLabel(period) {
  const date = parseDate(period);
  return date ? `${MONTHS[date.getMonth()]} ${date.getFullYear()}` : String(period);
}

export function ago(iso, now = Date.now()) {
  const minutes = Math.floor((now - new Date(iso).getTime()) / 60000);
  if (!Number.isFinite(minutes)) return "";
  if (minutes < 1) return "just now";
  const [count, unit] = minutes < 60 ? [minutes, "minute"]
    : minutes < 1440 ? [Math.floor(minutes / 60), "hour"]
    : [Math.floor(minutes / 1440), "day"];
  return `${count} ${unit}${count === 1 ? "" : "s"} ago`;
}
