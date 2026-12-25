// The financial statements: reading them, and the ratios, growth and margins worked out from them.
// Everything here takes the stock's data and returns values; nothing touches the page.
import { isNumber, parseDate, percent1 } from "./format.js";

const YEAR_MS = 365.25 * 24 * 60 * 60 * 1000;
export const STATEMENTS = [
  ["income", "Income statement", "incomeStatement"],
  ["balance", "Balance sheet", "balanceStatement"],
  ["cash", "Cash flow", "cashFlowStatement"],
  ["ratios", "Ratios", null],
];
const NET_INCOME = ["Net Income", "Net Income Common Stockholders", "Net Income Continuous Operations"];
const EQUITY = ["Stockholders Equity", "Common Stock Equity", "Total Equity Gross Minority Interest"];
const CASH = ["Cash, Equivalents & Short Term Investments", "Cash & Cash Equivalents"];
export const SHARES = ["Diluted Average Shares", "Shares Outstanding"];

export const isLatest = period => period === "TTM" || period === "MRQ";

/** Oldest first with the latest (TTM or MRQ) at the end; the server sends newest first. */
function oldestFirst(statement) {
  const order = (statement?.periods || []).map((period, index) => ({ period, index })).sort((a, b) =>
    isLatest(a.period) - isLatest(b.period) || String(a.period).localeCompare(String(b.period)));
  return {
    periods: order.map(item => item.period),
    rows: (statement?.rows || []).map(row => ({ ...row, raw: order.map(item => row.raw[item.index]), values: order.map(item => row.values[item.index]) })),
  };
}

/** One statement ("income", "balance", "cash" or "ratios") for "annual" or "quarterly". */
export function statementFor(data, key, span) {
  if (key === "ratios") return ratiosFor(data, span);
  const field = STATEMENTS.find(([name]) => name === key)[2];
  return oldestFirst(data[field]?.[span]);
}

export function findRow(statement, labels) {
  for (const label of labels) {
    const row = statement.rows.find(item => item.label === label);
    if (row) return row;
  }
  return null;
}

/** The value of the first of these lines, in a period. The TTM of one statement is the MRQ of another. */
export function valueAt(statement, labels, period) {
  const index = isLatest(period) ? statement.periods.findIndex(isLatest) : statement.periods.indexOf(period);
  return index < 0 ? null : findRow(statement, labels)?.raw[index] ?? null;
}

const divide = (top, bottom) => (isNumber(top) && isNumber(bottom) && bottom !== 0 ? top / bottom : null);

/** Returns on assets, equity, invested capital and gross plant, for every period. */
export function ratiosFor(data, span) {
  const income = statementFor(data, "income", span), balance = statementFor(data, "balance", span);
  const periods = income.periods.length ? income.periods : balance.periods;
  const invested = period => {
    const equity = valueAt(balance, EQUITY, period);
    return equity === null ? null : equity + (valueAt(balance, ["Total Debt"], period) ?? 0) - (valueAt(balance, CASH, period) ?? 0);
  };
  const adjusted = period => valueAt(income, ["Adjusted Net Income"], period);
  const lines = {
    ROA: period => divide(valueAt(income, NET_INCOME, period), valueAt(balance, ["Total Assets"], period)),
    ROE: period => divide(valueAt(income, NET_INCOME, period), valueAt(balance, EQUITY, period)),
    ROIC: period => {
      const operating = valueAt(income, ["Operating Income"], period);
      const tax = valueAt(income, ["Tax Rate"], period) ?? 0;
      return divide(operating === null ? null : operating * (1 - tax), invested(period));
    },
    "Adj ROIC": period => divide(adjusted(period), invested(period)),
    ROGPPE: period => divide(adjusted(period), valueAt(balance, ["Gross PP&E", "Net PP&E"], period)),
  };
  return {
    periods,
    rows: Object.entries(lines).map(([label, calculate]) => {
      const raw = periods.map(calculate);
      return { label, kind: "percent", raw, values: raw.map(percent1) };
    }),
  };
}

/** The date the TTM or MRQ column runs up to: the newest quarter. */
export function latestQuarter(data, key = "income") {
  const field = STATEMENTS.find(([name]) => name === key)[2] || "incomeStatement";
  return (data[field]?.quarterly?.periods || [])[0] || "";
}

/**
 * Change from the period before, for each column: {rate, change} or null.
 * Annual rates are per year, whatever the gap between columns. A change of sign has no rate.
 * mode is "yoy" or "qoq" and only matters for quarters.
 */
export function growth(raw, periods, { span = "annual", mode = "yoy", latest = "" } = {}) {
  return raw.map((value, index) => {
    const before = previousIndex(raw, periods, index, span, mode);
    const old = raw[before];
    if (!value || !old || value > 0 !== old > 0) return null;
    let years = 1;
    if (span === "annual") {
      const end = parseDate(isLatest(periods[index]) ? latest : periods[index]);
      const start = parseDate(periods[before]);
      if (end && start) years = (end - start) / YEAR_MS;
      if (years <= 0) return null; // the TTM is the fiscal year that just ended
      if (isLatest(periods[index]) && value === old) return null;
    }
    return { rate: (Math.abs(value) / Math.abs(old)) ** (1 / years) - 1, change: value - old };
  });
}

function previousIndex(raw, periods, index, span, mode) {
  if (span === "annual") {
    let before = index - 1;
    while (before >= 0 && !raw[before]) before -= 1;
    return before;
  }
  if (mode === "qoq") return index - 1;
  const date = parseDate(periods[index]);
  if (!date) return -1;
  const target = new Date(date.getFullYear() - 1, date.getMonth(), date.getDate());
  return periods.findIndex(period => Math.abs(parseDate(period) - target) < 15 * 24 * 60 * 60 * 1000);
}

/** Each value as a share of revenue, or of total assets on the balance sheet. */
export function margins(data, key, row, periods, span) {
  const [source, label] = key === "balance" ? ["balance", "Total Assets"] : ["income", "Total Revenue"];
  const base = statementFor(data, source, span);
  return row.raw.map((value, index) => divide(value, valueAt(base, [label], periods[index])));
}

/** Whether a line's name matches a search. Commas separate alternatives; words match from their start. */
export function matchesSearch(label, search) {
  const wanted = String(search || "").toLowerCase().split(",").map(part => part.match(/[a-z0-9]+/g)).filter(Boolean);
  const words = label.toLowerCase().match(/[a-z0-9]+/g) || [];
  return !wanted.length || wanted.some(tokens => tokens.every(token => words.some(word => word.startsWith(token))));
}

const plain = value => String(Number(value.toPrecision(12)));

/** Tab-separated text for pasting into a spreadsheet: money and shares in billions, the rest as is. */
export function copyText(sections, withTitles = sections.length > 1) {
  const cell = (row, index) => {
    const value = row.raw[index];
    if (!isNumber(value)) return "";
    if (row.kind === "percent") return `${plain(+(value * 100).toFixed(4))}%`;
    return plain(row.kind === "per_share" ? value : value / 1e9);
  };
  return sections.filter(({ statement }) => statement.rows.length).map(({ title, statement: { periods, rows } }) => [
    ...(withTitles ? [title] : []),
    ["Line item", ...periods].join("\t"),
    ...rows.map(row => [row.label, ...periods.map((_, index) => cell(row, index))].join("\t")),
  ].join("\n")).join("\n\n");
}

/** The same lines as a CSV file with exact US dollar amounts. */
export function csvText(sections) {
  const quote = text => (/[",\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text);
  return sections.filter(({ statement }) => statement.rows.length).map(({ title, statement: { periods, rows } }) => [
    ["Statement", "Line item", ...periods],
    ...rows.map(row => [title, row.label, ...row.raw.map(value => (isNumber(value) ? plain(value) : ""))]),
  ].map(line => line.map(quote).join(",")).join("\r\n")).join("\r\n\r\n");
}

/** Rows for the Metrics tables: yearly columns then TTM, with a line's amounts (raw) and its growth or margin. */
export function history(data, labels, measure) {
  const income = statementFor(data, "income", "annual");
  const row = findRow(income, labels);
  const values = !row ? income.periods.map(() => null)
    : measure === "growth" ? growth(row.raw, income.periods, { latest: latestQuarter(data) })
    : margins(data, "income", row, income.periods, "annual");
  return { kind: row?.kind, periods: income.periods, raw: row?.raw || income.periods.map(() => null), values };
}
