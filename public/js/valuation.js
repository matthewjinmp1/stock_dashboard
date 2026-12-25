// The headline metrics once the editable assumptions are applied. Pure: data in, metrics out.
import { byKind, isNumber, parseDate, short } from "./format.js";
import { isLatest, statementFor, valueAt } from "./statements.js";

export const DISCOUNT_RATE = 0.10;
export const ASSUMPTIONS = [
  ["margin", "Adj operating margin"],
  ["cy_growth", "CY revenue growth"],
  ["ny_growth", "NY revenue growth"],
  ["medianTaxRate", "Tax rate"],
];
const YEAR_MS = 365.25 * 24 * 60 * 60 * 1000;

const over = (top, bottom) => (top && bottom ? top / bottom : null);

/** Rates outside 0 to 40% come from one-off items, so 20% is used instead. */
export const saneTaxRate = rate => (!rate ? 0 : rate > 0 && rate <= 0.4 ? rate : 0.2);

export function lastFiscalYear(data) {
  return parseDate(statementFor(data, "income", "annual").periods.filter(period => !isLatest(period)).at(-1));
}

/** How far ahead this fiscal year (1) or the next (2) ends, and what that does to its earnings. */
export function discountFor(data, yearsAhead) {
  const last = lastFiscalYear(data);
  const date = last && new Date(last.getFullYear() + yearsAhead, last.getMonth(), last.getDate());
  const today = parseDate(data.pulledAt) || new Date();
  const years = date ? Math.max(0, (date - today) / YEAR_MS) : 0;
  return { date, years, factor: (1 + DISCOUNT_RATE) ** years };
}

/**
 * All metrics as {name: {raw, display, kind}}: the server's, plus the multiples, with everything
 * that depends on an edited assumption worked out again. edits is {margin, cy_growth, ...} as fractions.
 */
export function applyAssumptions(data, edits = {}) {
  const metrics = { ...data.metrics };
  const raw = name => (isNumber(metrics[name]?.raw) ? metrics[name].raw : 0);
  const set = (name, value, kind) => {
    const number = isNumber(value) ? value : null;
    metrics[name] = { raw: number, display: byKind(number, kind), kind };
  };
  const edited = name => edits[name] !== undefined;

  const margin = edits.margin ?? raw("margin");
  const cyGrowth = edits.cy_growth ?? raw("cy_growth"), nyGrowth = edits.ny_growth ?? raw("ny_growth");
  const taxRate = edits.medianTaxRate ?? saneTaxRate(raw("medianTaxRate"));
  if (edited("margin")) set("margin", margin, "percent");
  if (edited("cy_growth")) set("cy_growth", cyGrowth, "percent");
  if (edited("ny_growth")) set("ny_growth", nyGrowth, "percent");
  if (edited("medianTaxRate") || isNumber(metrics.medianTaxRate?.raw)) set("medianTaxRate", taxRate, "percent");

  const income = statementFor(data, "income", "annual");
  const lastYear = income.periods.filter(period => !isLatest(period)).at(-1);
  const revenue = raw("revenue");
  const lastRevenue = raw("cyRevenueBase") || valueAt(income, ["Total Revenue"], lastYear) || revenue;
  const cyRevenue = edited("cy_growth") || !raw("cy_revenue") ? lastRevenue * (1 + cyGrowth) : raw("cy_revenue");
  const nyRevenue = edited("cy_growth") || edited("ny_growth") || !raw("ny_revenue") ? cyRevenue * (1 + nyGrowth) : raw("ny_revenue");
  set("lastYearRevenue", lastRevenue || null, "money");
  set("cy_revenue", cyRevenue || null, "money");
  set("ny_revenue", nyRevenue || null, "money");

  // Adjusted operating income, before and after tax
  const adjusted = edited("margin") ? revenue * margin : raw("adj_income") || revenue * margin;
  const keep = 1 - taxRate;
  const cyAdjusted = cyRevenue * margin, nyAdjusted = nyRevenue * margin;
  set("adj_income", adjusted, "money");
  set("afterTaxAdjIncome", adjusted * keep || null, "money");
  set("cy_adj_inc", cyAdjusted || null, "money");
  set("ny_adj_inc", nyAdjusted || null, "money");
  set("cyAfterTaxAdjIncome", cyAdjusted * keep || null, "money");
  set("nyAfterTaxAdjIncome", nyAdjusted * keep || null, "money");
  // Per share on the same share count as the TTM's adjusted EPS
  const shares = over(valueAt(income, ["Adjusted Net Income"], "TTM"), valueAt(income, ["Adjusted EPS"], "TTM")) || raw("shares");
  set("cyAdjustedEps", over(cyAdjusted * keep, shares), "per_share");
  set("nyAdjustedEps", over(nyAdjusted * keep, shares), "per_share");
  set("adjEbitGrossPpe", over(adjusted * keep, raw("grossPpe")), "percent");
  set("roc", over(adjusted * keep, raw("netWorkingCapital") + raw("netFixedAssets")), "percent");
  set("capexAdjIncome", adjusted ? raw("investmentCapex") / adjusted : null, "percent");
  if (edited("margin")) set("rndAdjIncome", over(raw("rndAdjIncome") * (data.metrics.adj_income?.raw || 0), adjusted), "percent");

  // Multiples. The forward ones discount next years' earnings back to today.
  const value = raw("ev") || raw("derivedEnterpriseValue") || raw("marketCap");
  const cap = raw("marketCap");
  set("ev_adj_ebit", over(value, adjusted * keep), "ratio");
  set("ev_cy_ebit", over(value * discountFor(data, 1).factor, cyAdjusted * keep), "ratio");
  set("ev_ny_ebit", over(value * discountFor(data, 2).factor, nyAdjusted * keep), "ratio");
  set("priceSales", over(cap, revenue), "ratio");
  set("priceCySales", over(cap, cyRevenue), "ratio");
  set("priceNySales", over(cap, nyRevenue), "ratio");

  // Yahoo has no gross profit estimates: the revenue estimates at today's gross margin.
  const grossProfit = valueAt(income, ["Gross Profit"], "TTM") || revenue * raw("grossMargin");
  const grossMargin = over(grossProfit, revenue) || 0;
  set("grossProfit", grossProfit || null, "money");
  set("cyGrossProfit", cyRevenue * grossMargin || null, "money");
  set("nyGrossProfit", nyRevenue * grossMargin || null, "money");
  set("priceGrossProfit", over(cap, grossProfit), "ratio");
  set("priceCyGrossProfit", over(cap, cyRevenue * grossMargin), "ratio");
  set("priceNyGrossProfit", over(cap, nyRevenue * grossMargin), "ratio");

  // Years of adjusted earnings needed to pay off net debt: 0 with net cash, endless without earnings
  const netDebt = Math.max(-raw("netCash"), 0);
  set("netDebt", netDebt, "money");
  const years = !netDebt ? 0 : adjusted * keep > 0 ? netDebt / (adjusted * keep) : null;
  metrics.netDebtAdjIncome = { raw: years, display: years === null ? "∞" : short(years), kind: "ratio" };
  return metrics;
}

/** "33.9", "33.9%" or " 5 " typed by hand, as a fraction; null if it isn't a number. */
export function parsePercentInput(text) {
  const cleaned = String(text).replace(/[%,\s]/g, "");
  return cleaned && Number.isFinite(+cleaned) ? +cleaned / 100 : null;
}
