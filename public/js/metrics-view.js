// The Metrics page: tables of multiples, growth, margins and returns, and short lists of the rest.
import { byKind, esc, isNumber, money, parseDate, percent, percent1, short, signed } from "./format.js";
import { SHARES, history, isLatest, ratiosFor } from "./statements.js";
import { ASSUMPTIONS, applyAssumptions, parsePercentInput } from "./valuation.js";
import { explain } from "./calc.js";
import { CATEGORIES, prefs, save, setAssumption } from "./prefs.js";
import { $, onClick, tabs } from "./ui.js";

const TITLES = Object.fromEntries(CATEGORIES.map(name => [name, name[0].toUpperCase() + name.slice(1)]));
const LISTS = ["market", "quality", "leverage", "analyst"];

let stock = null;      // what the server sent
let metrics = null;    // the same with the assumptions applied
let openPanel = () => {};
let sandbox = null;

// ---- building blocks ----

/** A number that opens its working when clicked, or plain text if it has none. */
function figure(name, text = metrics[name]?.display ?? "--") {
  if (text === "--") return `<span class="none">--</span>`;
  return explain(stock, metrics, name) ? `<button type="button" class="figure" data-explain="${name}" title="Show the working">${esc(text)}</button>` : esc(text);
}

function table(title, columns, rows, note = "") {
  return `<section class="card">
    <h2>${title}${note ? ` <small>${note}</small>` : ""}</h2>
    <div class="scroll"><table class="grid">
      <thead><tr><th></th>${columns.map(([label, hint]) => `<th${hint ? ` title="${esc(hint)}"` : ""}>${label}</th>`).join("")}</tr></thead>
      <tbody>${rows.map(([label, cells]) => `<tr><th scope="row">${label}</th>${cells.map(cell => `<td>${cell}</td>`).join("")}</tr>`).join("")}</tbody>
    </table></div>
  </section>`;
}

function list(title, rows) {
  return `<section class="card"><h2>${title}</h2><dl class="facts">${rows.map(([label, value, hint]) =>
    `<div${hint ? ` title="${esc(hint)}"` : ""}><dt>${label}</dt><dd>${value}</dd></div>`).join("")}</dl></section>`;
}

const NONE = '<span class="none">--</span>';
const rate = value => (isNumber(value) ? `<span class="${value < 0 ? "neg" : ""}">${percent1(value)}</span>` : NONE);

/** A Growth cell: the amount itself, with its growth rate under it. */
const amount = (value, kind, growth = "") => (!isNumber(value) ? NONE
  : `${byKind(value, kind)}${growth && `<span class="moved">${growth}</span>`}`);
const past = (value, cell, kind) => amount(value, kind, cell ? (kind === "shares" ? percent1(cell.rate) : rate(cell.rate)) : "");

/** A tiny line of how a row has moved, for the last column. */
function trend(values) {
  const points = values.filter(isNumber);
  if (points.length < 3) return "";
  const low = Math.min(...points), high = Math.max(...points), range = high - low || 1;
  const at = points.map((value, index) => [2 + (index * 52) / (points.length - 1), 15 - ((value - low) / range) * 12]);
  return `<svg class="trend" viewBox="0 0 56 18" width="56" height="18" aria-hidden="true"><polyline points="${at.map(point => point.map(n => n.toFixed(1)).join(",")).join(" ")}"/><circle cx="${at.at(-1)[0].toFixed(1)}" cy="${at.at(-1)[1].toFixed(1)}" r="2"/></svg>`;
}

const yearHeading = period => (isLatest(period) ? ["TTM", "Trailing twelve months"] : [String(parseDate(period).getFullYear()), `Fiscal year to ${period}`]);

// ---- sections ----

const sections = {
  valuation() {
    const row = (label, names) => [label, names.map(name => figure(name))];
    return table("Valuation", [["TTM", "Trailing twelve months"], ["CY", "Current fiscal year, analysts' estimates"], ["NY", "Next fiscal year, analysts' estimates"]], [
      row("Adjusted PE", ["ev_adj_ebit", "ev_cy_ebit", "ev_ny_ebit"]),
      row('P/E <small title="The first column is the last fiscal year">from last FY</small>', ["priceCurrentEps", "priceCyEps", "priceNyEps"]),
      row("Price / sales", ["priceSales", "priceCySales", "priceNySales"]),
      row("Price / gross profit", ["priceGrossProfit", "priceCyGrossProfit", "priceNyGrossProfit"]),
    ]);
  },

  growth() {
    const lines = [["Revenue", ["Total Revenue"]], ["Gross profit", ["Gross Profit"]], ["Adj operating income", ["Adjusted Operating Income"]],
      ["Adjusted EPS", ["Adjusted EPS"]], ["Shares", SHARES]].map(([label, labels]) => ({ ...history(stock, labels, "growth"), label }));
    const periods = lines[0].periods;
    const used = periods.map((period, index) => index).filter(index => lines.some(line => line.values[index]));
    const ahead = {
      Revenue: [["cy_growth", "cy_revenue"], ["ny_growth", "ny_revenue"]].map(([name, to]) =>
        amount(metrics[to].raw, "money", `<span class="${metrics[name]?.raw < 0 ? "neg" : ""}">${figure(name, percent1(metrics[name]?.raw))}</span>`)),
      // No estimates for these: the revenue estimates at the trailing margin
      "Gross profit": ["cyGrossProfit", "nyGrossProfit"].map(name => amount(metrics[name].raw, "money")),
      "Adj operating income": ["cy_adj_inc", "ny_adj_inc"].map(name => amount(metrics[name].raw, "money")),
      "Adjusted EPS": ["cyAdjustedEps", "nyAdjustedEps"].map(name => amount(metrics[name].raw, "per_share")),
    };
    const rows = lines.map(({ label, kind, raw, values }) =>
      [label, [...used.map(index => past(raw[index], values[index], kind)), ...(ahead[label] || [NONE, NONE])]]);
    const eps = [["currentYearEpsGrowth", "currentYearEps"], ["nextYearEpsGrowth", "nextYearEps"]]
      .map(([name, to]) => amount(metrics[to].raw, "per_share", rate(metrics[name].raw)));
    rows.splice(4, 0, ["EPS, analysts", [...used.map(() => NONE), ...eps]]);
    const hint = year => `${year} fiscal year: analysts' revenue and EPS; the other lines are that revenue at the trailing margin`;
    return table("Growth", [...used.map(index => yearHeading(periods[index])), ["CY", hint("Current")], ["NY", hint("Next")]], rows, "a year");
  },

  margins() {
    const lines = [["Gross", ["Gross Profit"]], ["Adj operating", ["Adjusted Operating Income"]], ["Net", ["Net Income"]]]
      .map(([label, labels]) => ({ ...history(stock, labels, "margin"), label }));
    const { periods } = lines[0];
    const rows = lines.map(({ label, values }) => [label, [
      ...values.map((value, index) => (label === "Adj operating" && isLatest(periods[index]) ? figure("margin", percent1(metrics.margin.raw)) : rate(value))),
      NONE, NONE, trend(values)]]);
    const estimated = names => names.map(name => (isNumber(metrics[name].raw) ? figure(name, percent1(metrics[name].raw)) : NONE));
    const [last, ...ahead] = estimated(["lastYearEstimatedNetMargin", "currentYearEstimatedNetMargin", "nextYearEstimatedNetMargin"]);
    const lastYear = periods.filter(period => !isLatest(period)).length - 1;
    rows.push(["Net, analysts' EPS", [...periods.map((_, index) => (index === lastYear ? last : NONE)), ...ahead, ""]]);
    return table("Margins", [...periods.map(yearHeading), ["CY", "Current fiscal year, estimate"], ["NY", "Next fiscal year, estimate"], ["Trend"]], rows);
  },

  returns() {
    const { periods, rows } = ratiosFor(stock, "annual");
    const built = rows.map(({ label, raw }) => [label, [
      ...raw.map((value, index) => (label === "ROGPPE" && isLatest(periods[index]) ? figure("adjEbitGrossPpe", percent1(metrics.adjEbitGrossPpe.raw)) : rate(value))),
      trend(raw)]]);
    built.push(["ROC", [...periods.map(period => (isLatest(period) && isNumber(metrics.roc.raw) ? figure("roc", percent1(metrics.roc.raw)) : NONE)), ""]]);
    return table("Returns", [...periods.map(yearHeading), ["Trend"]], built);
  },

  quality: () => list("Quality", [
    ["Investment rate", figure("capexAdjIncome"), "Capex beyond depreciation, as a share of adjusted operating income"],
    ["R&amp;D / adj operating income", figure("rndAdjIncome")],
    ["Tax rate", figure("medianTaxRate"), "The middle of the yearly rates; 20% where they are out of the ordinary"],
  ]),

  market() {
    const cash = metrics.netCash.raw;
    return list("Market", [
      ["Market cap", figure("marketCap")],
      [cash < 0 ? "Net debt" : "Net cash", figure("netCash", money(isNumber(cash) ? Math.abs(cash) : null))],
      ["Our EV", figure("derivedEnterpriseValue"), "Market cap less net cash"],
      ["Dividend yield", figure("dividendYield")],
      ["Beta", figure("beta")],
      ["Sold short", figure("shortFloat"), "Share of all shares that are sold short"],
      ["Cost of one trade", figure("transactionCost"), "Half the bid-ask spread. It looks far too wide outside trading hours."],
    ]);
  },

  leverage: () => list("Leverage", [["Net debt / adjusted net income", figure("netDebtAdjIncome"), "Years of earnings needed to pay off net debt"]]),

  analyst: () => priceTargets() + ratings() + superinvestors(),
};

function priceTargets() {
  const [low, mean, high, price] = ["targetLowPrice", "targetMeanPrice", "targetHighPrice", "currentPrice"].map(name => metrics[name].raw);
  if (!low || !mean || !high || !price) return `<section class="card"><h2>Price targets</h2><p class="empty">No analyst targets.</p></section>`;
  const from = Math.min(low, price), to = Math.max(high, price);
  const at = value => `${(((value - from) / (to - from || 1)) * 100).toFixed(1)}%`;
  const item = (label, name, value) => `<div><dt>${label}</dt><dd>${figure(name, short(value))} ${`<small class="${value < price ? "neg" : "pos"}">${signed(value / price - 1, percent)}</small>`}</dd></div>`;
  return `<section class="card"><h2>Price targets</h2>
    <div class="track" role="img" aria-label="Targets from ${short(low)} to ${short(high)}, average ${short(mean)}, price ${short(price)}">
      <i class="range" style="left:${at(low)};right:calc(100% - ${at(high)})"></i>
      <i class="mean" style="left:${at(mean)}" title="Average target ${short(mean)}"></i>
      <i class="now" style="left:${at(price)}" title="Price ${short(price)}"></i>
    </div>
    <p class="key"><span><i class="now"></i>Price ${short(price)}</span><span><i class="mean"></i>Average target</span></p>
    <dl class="facts">${item("Low", "targetLowPrice", low)}${item("Average", "targetMeanPrice", mean)}${item("High", "targetHighPrice", high)}</dl>
  </section>`;
}

const RATINGS = [["strongBuy", "Strong buy", 5], ["buy", "Buy", 4], ["hold", "Hold", 3], ["sell", "Sell", 2], ["strongSell", "Strong sell", 1]];

function ratings() {
  const counts = RATINGS.map(([name, label, stars]) => ({ name, label, stars, count: stock.recommendations[name] || 0 }));
  const total = counts.reduce((sum, item) => sum + item.count, 0);
  const stars = total ? counts.reduce((sum, item) => sum + item.count * item.stars, 0) / total
    : stock.recommendationMean ? 6 - stock.recommendationMean : null;
  if (stars === null) return `<section class="card"><h2>Ratings</h2><p class="empty">No analyst ratings.</p></section>`;
  return `<section class="card"><h2>Ratings <small>${stars.toFixed(1)} of 5${total ? `, ${total} analysts` : ""}</small></h2>
    ${total ? `<div class="stack">${counts.filter(item => item.count).map(item =>
      `<i class="${item.name}" style="flex:${item.count}" title="${item.label}: ${item.count}"></i>`).join("")}</div>
    <dl class="facts">${counts.map(item => `<div><dt><i class="dot ${item.name}"></i>${item.label}</dt><dd>${item.count} <small>${Math.round((item.count / total) * 100)}%</small></dd></div>`).join("")}</dl>` : ""}
  </section>`;
}

function superinvestors() {
  const data = stock.dataroma;
  if (!data) return "";
  const trades = side => (side ? `${esc(side.total)} <small>${esc(side.transactions)} trades</small>` : NONE);
  return list("Superinvestors and insiders", [
    ["Funds that own it", esc(data.ownershipCount ?? "--")], ["Ownership rank", esc(data.ownershipRank ?? "--")],
    ["Share of all portfolios", esc(data.portfolioPercent ?? "--")], ["Hold price", esc(data.holdPrice ?? "--")],
    ["Insider buys", trades(data.insiderBuys)], ["Insider sells", trades(data.insiderSells)],
  ]);
}

// ---- assumptions ----

function assumptionsBar() {
  const edits = prefs.assumptions[stock.ticker] || {};
  const any = ASSUMPTIONS.some(([name]) => edits[name] !== undefined);
  return `<div class="assumptions" title="These feed the adjusted and forward figures. Type a new value to try it.">
    <span class="lead">Assumptions</span>
    ${ASSUMPTIONS.map(([name, label]) => `<label class="${edits[name] !== undefined ? "edited" : ""}">${label}
      <input data-assumption="${name}" inputmode="decimal" autocomplete="off" value="${esc(percent(metrics[name]?.raw))}"></label>`).join("")}
    <button type="button" class="quiet" data-reset ${any ? "" : "hidden"}>Reset</button>
  </div>`;
}

function commit(input) {
  const name = input.dataset.assumption, value = parsePercentInput(input.value);
  const shown = input.defaultValue;
  if (input.value.trim() === shown) return;
  if (value === null) {
    // Cleared: back to the company's own figure. Anything unreadable: leave it as it was.
    if (input.value.trim()) { input.value = shown; return; }
    setAssumption(stock.ticker, name, undefined);
  } else {
    setAssumption(stock.ticker, name, value);
  }
  render();
}

// ---- the page ----

export function currentMetrics() {
  return metrics;
}

function sectionsHtml() {
  if (prefs.category !== "all") return `<div class="${prefs.category === "analyst" ? "cards" : "single"}">${sections[prefs.category]()}</div>`;
  const tables = ["valuation", "growth", "margins", "returns"].map(name => sections[name]()).join("");
  return `<div class="overview"><div>${tables}</div><div>${LISTS.map(name => sections[name]()).join("")}</div></div>`;
}

function render() {
  metrics = applyAssumptions(stock, prefs.assumptions[stock.ticker]);
  $("metrics-assumptions").innerHTML = assumptionsBar();
  $("metrics-categories").innerHTML = tabs("category", CATEGORIES.map(name => [name, TITLES[name]]), prefs.category);
  const body = $("metrics-body");
  if (prefs.category === "sandbox") {
    showSandbox(body);
  } else {
    sandbox?.destroy();
    body.innerHTML = sectionsHtml();
  }
  openPanel.refresh?.();
}

async function showSandbox(body) {
  if (!sandbox) {
    body.innerHTML = '<p class="empty">Opening Sandbox…</p>';
    try {
      sandbox = (await import("./sandbox.js")).createSandbox();
      await sandbox.ready;
    } catch (error) {
      sandbox = null;
      body.innerHTML = '<p class="empty">Sandbox could not be opened. Reload the page to try again.</p>';
      return;
    }
  }
  if (prefs.category === "sandbox" && body.isConnected) sandbox.render(body, metrics);
}

export function showMetrics(root, data, panel) {
  stock = data;
  openPanel = panel;
  root.innerHTML = `<nav id="metrics-categories" class="chips" role="tablist" aria-label="Metric categories"></nav>
    <div id="metrics-assumptions"></div><div id="metrics-body"></div>`;
  onClick(root, "[data-category]", button => { save("category", button.dataset.category); render(); });
  onClick(root, "[data-explain]", button => openPanel(() => explain(stock, metrics, button.dataset.explain)));
  onClick(root, "[data-reset]", () => {
    ASSUMPTIONS.forEach(([name]) => setAssumption(stock.ticker, name, undefined));
    render();
  });
  const bar = $("metrics-assumptions");
  bar.addEventListener("focusin", event => event.target.select?.());
  bar.addEventListener("change", event => commit(event.target));
  bar.addEventListener("keydown", event => {
    if (event.key === "Enter") event.target.blur();
    if (event.key === "Escape") { event.target.value = event.target.defaultValue; event.target.blur(); }
  });
  render();
}

