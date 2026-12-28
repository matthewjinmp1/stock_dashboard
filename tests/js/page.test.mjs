import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { store } from "./setup.mjs";
store.set("stock_metric_tab", "growth");
store.set("stock_dashboard_tab", "nonsense");
store.set("stock_search_counts", '{"AAPL":3,"TEST":9,"MSFT":5}');
store.set("stock_starred_tickers", "not json");
const { lineKey, prefs, rememberTicker, setAssumption, toggle } = await import("../../public/js/prefs.js");
const { byKind, money, percent, percent1, periodLabel, short } = await import("../../public/js/format.js");
const { catalogFor, checkFormula, evaluateFormulas, formatResult, variableName } = await import("../../public/js/formulas.js");
const { cleanLayout } = await import("../../public/js/sandbox.js").catch(() => ({}));
const { pickTicker } = await import("../../public/js/search.js");
const math = createRequire(import.meta.url)("../../public/vendor/math.js");

test("saved choices survive, and bad ones fall back", () => {
  assert.equal(prefs.category, "all", "the first visit after the redesign starts on All");
  assert.equal(prefs.page, "metrics");
  assert.deepEqual(prefs.starred, []);
  assert.deepEqual(prefs.recent, ["MSFT", "AAPL"]);
});

test("opening a stock is remembered", () => {
  rememberTicker("AAPL");
  assert.equal(store.get("stock_last_ticker"), "AAPL");
  assert.deepEqual(JSON.parse(store.get("stock_recent_tickers")), ["AAPL", "MSFT"]);
});

test("assumptions and toggles are saved and cleared", () => {
  setAssumption("AAPL", "margin", 0.3);
  assert.deepEqual(JSON.parse(store.get("stock_assumptions")), { AAPL: { margin: 0.3 } });
  setAssumption("AAPL", "margin", undefined);
  assert.equal(store.get("stock_assumptions"), "{}");
  toggle("starredLines", "income:Net Income");
  assert.equal(prefs.starredLines["income:Net Income"], true);
  toggle("starredLines", "income:Net Income");
  assert.equal(prefs.starredLines["income:Net Income"], undefined);
});

test("the shares line keeps choices made for diluted shares", () => {
  assert.equal(lineKey("income", "Shares Outstanding"), "income:Diluted Average Shares");
  assert.equal(lineKey("income", "Net Income", "growth"), "income:growth:Net Income");
});

test("number formats", () => {
  assert.equal(money(4.98e12), "4.98T");
  assert.equal(money(-23.4e9), "-23.4B");
  assert.equal(percent(0.0807), "8.07%");
  assert.equal(percent1(0.224), "22.4%");
  assert.equal(short(36.84), "36.8");
  assert.equal(byKind(null, "money"), "--");
  assert.equal(periodLabel("2026-09-30"), "Sep 2026");
});

test("what Enter opens", () => {
  const found = [{ ticker: "AAPL", name: "Apple" }, { ticker: "APLE", name: "Apple Hospitality" }];
  assert.equal(pickTicker("apple", found), "AAPL");
  assert.equal(pickTicker("aple", found), "APLE");
  assert.equal(pickTicker("googl", [{ ticker: "GOOG", name: "Alphabet" }]), "GOOGL");
  assert.equal(pickTicker("ntdoy", []), "NTDOY");
  assert.equal(pickTicker("ant", [{ ticker: "ANT", name: "Anthropic" }, { ticker: "ANTO.L", name: "Antofagasta" }]), "ANT");
});

const catalog = catalogFor({ marketCap: { raw: 500, display: "500" }, revenue: { raw: 100, display: "100" }, margin: { raw: 0.25, display: "25%" }, beta: { raw: null, display: "--" } });
const run = formulas => evaluateFormulas(math, catalog, formulas.map(([name, expression], id) => ({ id, name, expression })));

test("formulas use metrics and each other", () => {
  assert.equal(variableName("marketCap"), "market_cap");
  assert.equal(variableName("3 years"), "value_3_years");
  const results = run([["Adjusted", "sales_multiple * (1 + margin)"], ["Sales multiple", "market_cap / revenue"]]);
  assert.equal(results.get(0).raw, 6.25);
  assert.equal(results.get(1).raw, 5);
  assert.equal(formatResult(5, "multiple"), "5x");
  assert.equal(formatResult(0.125, "percent"), "12.5%");
});

test("formula problems are explained", () => {
  const error = (...formulas) => run(formulas).get(0).error;
  assert.match(error(["A", "b + 1"], ["B", "a + 1"]), /depend on each other/);
  assert.match(error(["A", "nothing_here"]), /Unknown value/);
  assert.match(error(["A", "beta * 2"]), /not available/);
  assert.match(error(["Revenue", "1 + 1"]), /already the name/);
  assert.match(error(["A", "revenue / 0"]), /not a number/);
  assert.match(error(["A", ""]), /Add a formula/);
});

test("formulas can only do arithmetic", () => {
  const known = new Set(["revenue"]);
  for (const expression of ["revenue.constructor", "f(x) = x", "import({})", '"text"', "[1,2]", "x = 4"]) {
    assert.ok(checkFormula(math, expression, known).error, expression);
  }
  assert.equal(checkFormula(math, "max(revenue, 2) ^ 2", known).error, "");
});

test("a saved Sandbox layout is kept, and nonsense is repaired", () => {
  const { widgets } = cleanLayout({ version: 3, widgets: [{ id: "a", title: "Mine", x: 311, y: 159, w: 611, h: 301, metrics: ["ev"] }, { w: "wide" }] });
  assert.deepEqual(widgets[0], { id: "a", title: "Mine", x: 311, y: 159, w: 611, h: 301, metrics: ["ev"], formulas: [] });
  assert.equal(widgets[1].w, 400);
  assert.deepEqual(cleanLayout(null).widgets, []);
});
