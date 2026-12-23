import test from "node:test";
import assert from "node:assert/strict";
import { company } from "./setup.mjs";
const { copyText, csvText, growth, history, margins, matchesSearch, ratiosFor, statementFor, valueAt } = await import("../../public/js/statements.js");

const rates = cells => cells.map(cell => (cell ? +(cell.rate * 100).toFixed(1) : null));

test("statements read oldest first with the latest column at the end", () => {
  const income = statementFor(company(), "income", "annual");
  assert.deepEqual(income.periods, ["2023-12-31", "2024-12-31", "2025-12-31", "TTM"]);
  assert.deepEqual(income.rows[0].raw.map(value => value / 1e9), [100, 120, 144, 150]);
});

test("the TTM of one statement lines up with the MRQ of another", () => {
  assert.equal(valueAt(statementFor(company(), "balance", "annual"), ["Total Assets"], "TTM"), 300e9);
});

test("ratios", () => {
  const { periods, rows } = ratiosFor(company(), "annual");
  const at = (label, period) => rows.find(row => row.label === label).raw[periods.indexOf(period)];
  assert.equal(at("ROA", "TTM"), 0.1);
  assert.equal(at("ROE", "2025-12-31"), 0.28);
  assert.equal(at("ROIC", "2025-12-31"), (40 * 0.75) / 120);
  assert.equal(at("Adj ROIC", "TTM"), 33 / 120);
  assert.equal(at("ROA", "2023-12-31"), null, "no balance sheet that year");
});

test("yearly growth, with the amount", () => {
  const cells = growth([100, 120, 144], ["2023-12-31", "2024-12-31", "2025-12-31"]);
  assert.deepEqual(rates(cells), [null, 20, 20]);
  assert.equal(cells[2].change, 24);
});

test("growth over a gap is per year", () => {
  assert.deepEqual(rates(growth([100, null, 121], ["2022-12-31", "2023-12-31", "2024-12-31"])), [null, null, 10]);
});

test("TTM growth is per year, up to the latest quarter", () => {
  const periods = ["2024-12-31", "2025-12-31", "TTM"];
  assert.deepEqual(rates(growth([100, 120, 132], periods, { latest: "2026-06-30" })), [null, 20, 21.2]);
  assert.equal(growth([100, 120, 120], periods, { latest: "2025-12-31" })[2], null, "the TTM is the year that just ended");
});

test("growth when negative", () => {
  const periods = ["2023-12-31", "2024-12-31"];
  assert.deepEqual(rates(growth([-7.62, -7.95], periods)), [null, 4.3], "a growing outflow has grown");
  assert.deepEqual(growth([-100, 50], periods), [null, null], "a change of sign has no rate");
});

test("quarterly growth on last year and last quarter", () => {
  const periods = ["2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31", "2025-03-31"], values = [100, 110, 120, 130, 150];
  assert.deepEqual(rates(growth(values, periods, { span: "quarterly", mode: "yoy" })), [null, null, null, null, 50]);
  assert.deepEqual(rates(growth(values, periods, { span: "quarterly", mode: "qoq" })), [null, 10, 9.1, 8.3, 15.4]);
});

test("margins use revenue, or total assets on the balance sheet", () => {
  const data = company(), balance = statementFor(data, "balance", "annual");
  assert.deepEqual(history(data, ["Gross Profit"], "margin").values, [0.4, 0.5, 0.5, 0.6]);
  assert.deepEqual(margins(data, "balance", { raw: [24e9, 28e9, 30e9] }, balance.periods, "annual"), [0.1, 0.1, 0.1]);
  assert.deepEqual(history(data, ["No such line"], "margin").values, [null, null, null, null]);
});

test("finding a line", () => {
  for (const [label, search, found] of [
    ["Operating Income", "op", true], ["Operating Income", "inc", true], ["Net Non Operating Interest Income Expense", "int inc", true],
    ["Cash, Equivalents & Short Term Investments", "eq sh inv", true], ["Total Revenue", "cash, rev", true],
    ["Operating Income", "come", false], ["Operating Income", "rev, cash", false], ["Operating Income", " ", true],
  ]) assert.equal(matchesSearch(label, search), found, `${label} / ${search}`);
});

test("copying and exporting", () => {
  const statement = { periods: ["2025-12-31", "TTM"], rows: [
    { label: "Total Revenue", kind: "money", raw: [1.5e9, null] }, { label: "Gross, all", kind: "percent", raw: [0.235, 0.24] },
    { label: "Adjusted EPS", kind: "per_share", raw: [2.5, 3] }] };
  assert.equal(copyText([{ title: "Income statement", statement }]),
    "Line item\t2025-12-31\tTTM\nTotal Revenue\t1.5\t\nGross, all\t23.5%\t24%\nAdjusted EPS\t2.5\t3");
  assert.equal(csvText([{ title: "Income statement", statement }]).split("\r\n")[1], "Income statement,Total Revenue,1500000000,");
  assert.match(csvText([{ title: "Income statement", statement }]), /"Gross, all"/);
});
