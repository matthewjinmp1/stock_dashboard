// Everything remembered between visits. ui-prefs.js mirrors these to the server, so they follow
// the user to other browsers and devices. The key names are older than this file; keep them.

const read = (key, fallback) => {
  try {
    const value = JSON.parse(localStorage.getItem(key));
    return value && typeof value === "object" && Array.isArray(value) === Array.isArray(fallback) ? value : fallback;
  } catch {
    return fallback;
  }
};
const choose = (key, options, fallback) => {
  const value = localStorage.getItem(key);
  return options.includes(value) ? value : fallback;
};
const write = (key, value) => {
  try {
    localStorage.setItem(key, typeof value === "string" ? value : JSON.stringify(value));
  } catch (error) {
    console.warn("Could not save", key, error);
  }
};

export const PAGES = ["metrics", "financials", "info"];
export const CATEGORIES = ["all", "valuation", "growth", "margins", "returns", "quality", "market", "leverage", "analyst", "sandbox"];
const STATEMENT_TABS = ["income", "balance", "cash", "ratios", "all"].flatMap(tab => [tab, `starred-${tab}`]);
const RECENT_LIMIT = 8;

// The "All" view arrived with the 2026 redesign: start there once, then remember the choice as before.
if (!localStorage.getItem("stock_all_view_added")) {
  write("stock_metric_tab", "all");
  write("stock_all_view_added", "1");
}
// The old page kept whole stocks here and every page load carried them. The server's copy is enough.
if (localStorage.getItem("stock_data_by_ticker") !== null) localStorage.removeItem("stock_data_by_ticker");

export const prefs = {
  page: choose("stock_dashboard_tab", PAGES, "metrics"),
  category: choose("stock_metric_tab", CATEGORIES, "all"),
  statementTab: choose("stock_statement_tab", STATEMENT_TABS, "income"),
  span: choose("stock_periodicity", ["annual", "quarterly"], "annual"),
  growthMode: choose("stock_quarterly_growth_mode", ["yoy", "qoq"], "yoy"),
  starredLines: read("stock_starred_accounts", {}),     // {"income:Net Income": true}
  extraLines: read("stock_statement_toggles", {}),      // {"income:growth:Net Income": true}
  assumptions: read("stock_assumptions", {}),           // {AAPL: {margin: 0.3}}
  starred: read("stock_starred_tickers", []),
  recent: read("stock_recent_tickers", mostSearched()),
};

const KEYS = {
  page: "stock_dashboard_tab", category: "stock_metric_tab", statementTab: "stock_statement_tab",
  span: "stock_periodicity", growthMode: "stock_quarterly_growth_mode", starredLines: "stock_starred_accounts",
  extraLines: "stock_statement_toggles", assumptions: "stock_assumptions", starred: "stock_starred_tickers",
  recent: "stock_recent_tickers",
};

export function save(name, value) {
  prefs[name] = value;
  write(KEYS[name], value);
}

export const lastTicker = () => localStorage.getItem("stock_last_ticker") || "";

/** Called only when this tab opens a stock, so an old tab never overwrites a newer choice. */
export function rememberTicker(ticker) {
  if (ticker === "TEST") return; // the made-up company
  write("stock_last_ticker", ticker);
  save("recent", [ticker, ...prefs.recent.filter(item => item !== ticker)].slice(0, RECENT_LIMIT));
}

/** The key a statement line's star and extras are saved under. Yahoo stopped sending diluted shares in
 * December 2026; the line that took its place keeps the choices made for it. */
export const lineKey = (statement, label, extra = "") =>
  `${statement}:${extra && `${extra}:`}${statement === "income" && label === "Shares Outstanding" ? "Diluted Average Shares" : label}`;

export function toggle(name, key) {
  const next = { ...prefs[name] };
  if (next[key]) delete next[key];
  else next[key] = true;
  save(name, next);
}

export function toggleStarred(ticker) {
  save("starred", prefs.starred.includes(ticker) ? prefs.starred.filter(item => item !== ticker) : [...prefs.starred, ticker]);
}

/** Set one assumption for a stock, or clear it with undefined. */
export function setAssumption(ticker, name, value) {
  const edits = { ...prefs.assumptions[ticker] };
  if (value === undefined) delete edits[name];
  else edits[name] = value;
  const all = { ...prefs.assumptions, [ticker]: edits };
  if (!Object.keys(edits).length) delete all[ticker];
  save("assumptions", all);
}

function mostSearched() {
  return Object.entries(read("stock_search_counts", {})).filter(([ticker]) => ticker !== "TEST")
    .sort((a, b) => b[1] - a[1]).slice(0, RECENT_LIMIT).map(([ticker]) => ticker);
}
