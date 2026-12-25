import test from "node:test";
import assert from "node:assert/strict";
import { company } from "./setup.mjs";
const { applyAssumptions, discountFor, parsePercentInput, saneTaxRate } = await import("../../public/js/valuation.js");
const { explain } = await import("../../public/js/calc.js");

const near = (actual, expected) => assert.ok(Math.abs(actual - expected) < 1e-9 * Math.max(1, Math.abs(expected)), `${actual} is not ${expected}`);

test("multiples without edits", () => {
  const metrics = applyAssumptions(company());
  near(metrics.ev_adj_ebit.raw, 920 / (45 * 0.75));
  near(metrics.priceSales.raw, 6);
  near(metrics.priceCySales.raw, 900 / 160);
  near(metrics.priceGrossProfit.raw, 10);
  near(metrics.priceNyGrossProfit.raw, 900 / (170 * 0.6));
  near(metrics.netDebtAdjIncome.raw, 20 / (45 * 0.75));
});

test("forward multiples discount next years' earnings", () => {
  const { years, factor } = discountFor(company(), 1);
  assert.ok(Math.abs(years - 0.5) < 0.01);
  near(applyAssumptions(company()).ev_cy_ebit.raw, (920 * factor) / (160 * 0.3 * 0.75));
});

test("an edited margin reaches everything built on it", () => {
  const metrics = applyAssumptions(company(), { margin: 0.2 });
  near(metrics.adj_income.raw, 30e9);
  near(metrics.ev_adj_ebit.raw, 920 / (30 * 0.75));
  near(metrics.capexAdjIncome.raw, 0.3);
  near(metrics.rndAdjIncome.raw, 0.3);
  near(metrics.adjEbitGrossPpe.raw, 0.225);
  near(metrics.priceSales.raw, 6);
});

test("edited growth this year carries into next year", () => {
  const metrics = applyAssumptions(company(), { cy_growth: 0.5 });
  near(metrics.cy_revenue.raw, 216e9);
  near(metrics.ny_revenue.raw, 216e9 * 1.05);
});

test("an edited growth of zero counts as an edit", () => near(applyAssumptions(company(), { cy_growth: 0 }).cy_revenue.raw, 144e9));

test("net debt against earnings", () => {
  const data = company();
  assert.equal(applyAssumptions(data, { margin: -0.1 }).netDebtAdjIncome.display, "∞");
  data.metrics.netCash.raw = 5e9;
  assert.equal(applyAssumptions(data, { margin: -0.1 }).netDebtAdjIncome.raw, 0);
});

test("tax rates out of the ordinary become 20%", () => assert.deepEqual([0.25, 0.9, -0.1, null].map(saneTaxRate), [0.25, 0.2, 0.2, 0]));

test("typed percentages", () => assert.deepEqual(["25%", " 5 ", "-2", "", "abc"].map(parsePercentInput), [0.25, 0.05, -0.02, null, null]));

test("the working ends in the number shown", () => {
  const data = company(), metrics = applyAssumptions(data, { margin: 0.2 });
  for (const name of ["ev_adj_ebit", "ev_cy_ebit", "ev_ny_ebit", "priceSales", "priceGrossProfit", "priceNyGrossProfit", "adjEbitGrossPpe", "netDebtAdjIncome"]) {
    assert.equal(explain(data, metrics, name).result[1], metrics[name].display, name);
  }
  assert.ok(!explain(data, metrics, "beta"));
});

test("adjusted EPS ahead is the revenue estimate at today's margin and share count", () => {
  const metrics = applyAssumptions(company());
  const shares = 33e9 / 3.3; // the TTM's adjusted net income and EPS
  near(metrics.cyAdjustedEps.raw, metrics.cyAfterTaxAdjIncome.raw / shares);
  near(metrics.nyAdjustedEps.raw, metrics.nyAfterTaxAdjIncome.raw / shares);
  near(applyAssumptions(company(), { margin: 0.6 }).cyAdjustedEps.raw, metrics.cyAdjustedEps.raw * 2);
});
